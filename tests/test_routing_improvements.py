"""Offline regression and exhaustive reference checks for routing changes."""
from itertools import product
from random import Random
import unittest

from mao.errors import BlockedError, ValidationError
from mao.orchestration import optimizer, templates
from mao.orchestration.schema import validate_principals
from mao.selector import routing_priorities
from scripts import shadow_pilot


class SearchTests(unittest.TestCase):
    def fixture(self, template, count):
        nodes = [{"id": name, "role": role, "depends_on": deps}
                 for name, role, deps, _ in templates.TEMPLATES[template]]
        self.plan = {"nodes": nodes, "template": template, "contract": {"risk": "normal"}, "retired": []}
        self.pools = {p: {"max_lanes": 4} for p in ("work", "other", "verify")}
        self.snapshot = {"usage": {p: {"wave_used": 0, "active_units": 0} for p in self.pools}}
        self.policy = {"routing": {}, "launch": {"max_parallel": 4},
                       "verifier": {"pool_id": "verify", "max_calls": 10}}
        self.choices = {node["id"]: [{"unit_id": str(i), "principal_id": str(i), "effort": "default",
                                     "pool_id": "work", "family": "f" + str(i), "ranking_margin": 0.2,
                                     "p90_seconds": 1} for i in range(count)] for node in nodes}

    def solve(self, strategy, **kwargs):
        self.policy["routing"]["strategy"] = strategy
        return optimizer.optimize(self.plan, self.choices, {}, self.snapshot, self.pools, self.policy, 0, set(), **kwargs)

    def test_offline_demo(self):
        data = shadow_pilot.demo()
        self.assertEqual(data["shadow"]["registrations"], 0)
        self.assertIsNone(data["coverage"]["ready_fraction"])
        self.assertIn("beta_gate", data["preview"]["details"]["skipped"][0]["reasons"])

    def test_equal_candidates(self):
        self.fixture("deliberation", 5)
        for strategy in ("quality", "economy", "balanced"):
            _, report = self.solve(strategy)
            self.assertFalse(report["truncated"])
            self.assertLess(report["steps"], 20000)
            self.assertEqual(report["estimated_worker_seconds"], 5)

    def test_family_separation_including_retired(self):
        self.fixture("direct", 3)
        self.choices["review"] = [self.choices["review"][0]]
        self.choices["execute"][1]["family"] = "f0"
        self.assertEqual(self.solve("quality")[0]["execute"]["unit_id"], "1")
        self.policy["routing"]["different_family"] = True
        self.assertEqual(self.solve("quality")[0]["execute"]["unit_id"], "2")
        self.plan["retired"] = [{"node": {"role": "worker", "id": "old"}, "principal_id": "old", "revision": 1}]
        with self.assertRaisesRegex(BlockedError, "Missing"):
            self.solve("quality")
        with self.assertRaises(BlockedError):
            self.solve("quality", retired_families={(1, "old"): "f0"})

    def test_small_search_matches_exhaustive_oracle(self):
        rng = Random(43)
        for _ in range(12):
            self.fixture("parallel", 3)
            self.pools["other"].update(scarcity="high", max_lanes=1)
            for options in self.choices.values():
                for item in options:
                    item.update(ranking_margin=rng.choice([0.1, 0.3, 0.2]), pool_id=rng.choice(["work", "other"]),
                                p90_seconds=rng.choice([None, 1, 3, 7]))
            for strategy in ("quality", "balanced", "economy"):
                actual, report = self.solve(strategy)
                self.assertFalse(report["truncated"])
                names = sorted(self.choices)
                # Iterate the entire product in the solver's deterministic domain order.
                best, winner = None, None
                for options in product(*(self.choices[name] for name in names)):
                    routes = dict(zip(names, options))
                    try:
                        validate_principals(self.plan, {k: r["principal_id"] for k, r in routes.items()})
                    except ValidationError:
                        continue
                    duration = optimizer._worker_span(self.plan["nodes"], routes,
                                                      {"work": 4, "other": 1}, 4)
                    margins = [r["ranking_margin"] for r in options]
                    scarce = sum(r["pool_id"] == "other" for r in options)
                    rank = routing_priorities(strategy, min(margins), scarce, duration)
                    index = {"quality": 1, "balanced": 2, "economy": 3}[strategy]
                    rank = (*rank[:index], -sum(margins) / len(names), *rank[index:])
                    if best is None or rank < best:
                        best, winner = rank, routes
                self.assertEqual(actual, winner)


class OfflineAnalysisTests(unittest.TestCase):
    def test_sample_size_comparison_preserves_gates_and_current_ranking(self):
        from mao.orchestration import learning
        route = {"gates": {"skill": {"L": 0.75, "threshold": 0.55}}, "p90_seconds": 10}
        frozen = {"groups": {str(n): {"n": n, "s": n, "p90_seconds": 8} for n in (4, 5, 50)},
                  "min_runs": 5, "ml_advice": False}
        def score(n, conservative):
            adjusted, _ = learning.adjusted(route, str(n), frozen, conservative=conservative)
            self.assertEqual(adjusted["gates"], route["gates"])
            return adjusted.get("ranking_margin")

        self.assertIsNone(score(4, True))
        self.assertAlmostEqual(score(5, False), 0.30)
        self.assertAlmostEqual(score(50, False), 0.30)
        self.assertLess(score(5, True), score(50, True))
        self.assertNotIn("ranking_margin", route)

    def test_sparse_groups_rolling_shared_and_availability(self):
        from mao.orchestration import evaluation
        rows = [{"analysis": {"boundary": "b", "target": "t", "depth": 1, "sources": 0, "criteria": 1,
                              "decision": 2 * i}, "features": [f"parallelizable={bool(i % 2)}"],
                 "run_id": str(i), "model": "model", "effort": "default", "cli_version": "1",
                 "adapter": "codex", "task_family": "coding", "workflow_role": "worker",
                 "dimensions": ["coupled_implementation"], "scope": str(i), "group": "same",
                 "risk": "low", "passed": bool(i % 2), "available": 2 * i + 1} for i in range(100)]
        report = evaluation.evaluate(rows + [rows[-1], {}])
        self.assertEqual(report["scored"], 80)
        self.assertEqual(report["excluded"], {"same_run_target": 1, "missing_context": 1})
        self.assertEqual(report["methods"]["exact"]["covered"], 0)
        self.assertEqual(report["methods"]["pooled"]["covered"], 80)
        self.assertEqual(report["methods"]["shared_ml"]["status"], "lower_loss")
        self.assertEqual(report["first_seen"], report["methods"])
        for row in rows:
            row["available"] = 300
        self.assertEqual(evaluation.evaluate(rows)["scored"], 0)
        for row in rows:
            row["available"] = row["analysis"]["decision"] + 1
            row["analysis"]["boundary"] = row["run_id"]
        self.assertEqual(evaluation.evaluate(rows)["scored"], 0)


class UsageTests(unittest.TestCase):
    def test_inclusive_tokens_and_partial_costs(self):
        from mao.orchestration.metering import estimate, token_counts, validate_prices
        from mao.orchestration.model_gateway import usage_record
        config = {"provider": "openai", "model": "test"}
        usage = usage_record(config, {"usage": {"input_tokens": 100, "output_tokens": 12,
                              "input_tokens_details": {"cached_tokens": 30},
                              "output_tokens_details": {"reasoning_tokens": 7}}})
        self.assertEqual((usage["cached_input_tokens"], usage["reasoning_tokens"]), (30, 7))
        prices = {"as_of": "2026-01-01", "currency": "USD", "commands": {"verifier": 0.01},
                  "rates": [{"provider": "openai", "model": "test", "input": 2, "output": 4, "cache_read": 1}]}
        validate_prices(prices)
        cost = estimate(prices, [], [usage], {"planner": 1, "verifier": 1}, 0)
        self.assertAlmostEqual(cost["estimated_total"], 0.010218)
        for partial in ({}, {"reported": False}, {**usage, "served_model": "other"},
                        {**usage, "multiple_models": True}, {**config, "requested_model": "test", "reported": True}):
            self.assertIsNone(estimate(prices, [partial], [], {}, 1)["estimated_total"])
        anthropic = usage_record({"provider": "anthropic", "model": "test"}, {
            "usage": {"input_tokens": 10, "cache_read_input_tokens": 5, "cache_creation_input_tokens": 7,
                      "output_tokens": 2}})
        schedule = {**prices, "rates": [{"provider": "anthropic", "model": "test", "input": 2,
                                         "output": 4, "cache_read": 1, "cache_write": 3}]}
        self.assertEqual(anthropic["total_input_tokens"], 22)
        self.assertAlmostEqual(estimate(schedule, [], [anthropic], {"planner": 1}, 0)["estimated_total"], 0.000054)
        self.assertIsNone(estimate(prices, [], [], {}, 1)["estimated_total"])
        with self.assertRaises(ValidationError):
            validate_prices({**prices, "commands": {"verifier": -1}})
        with self.assertRaises(ValidationError):
            token_counts({"input_tokens": 1, "cached_input_tokens": 2})
        with self.assertRaises(ValidationError):
            token_counts({"output_tokens": 1, "reasoning_tokens": True})

    def test_cli_usage_envelopes_and_missing_counters(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from mao.orchestration.automation_io import worker_usage
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "log"
            path.write_text(json.dumps({"type": "result", "usage": {"input_tokens": 12, "output_tokens": 5,
                                        "cache_read_input_tokens": 6, "cache_creation_input_tokens": 7}}))
            self.assertFalse(worker_usage("claude", path)["reported"])
            self.assertEqual(worker_usage("claude", path, structured=True)["input_tokens"], 25)
            path.write_text(json.dumps({"type": "result", "usage": {"input_tokens": 12, "output_tokens": 5}}))
            self.assertEqual(worker_usage("agy", path, structured=True)["output_tokens"], 5)
            path.write_text(path.read_text() * 2)
            self.assertFalse(worker_usage("claude", path, structured=True)["reported"])
            path.write_text("plain text containing 123 tokens")
            self.assertFalse(worker_usage("agy", path, structured=True)["reported"])
