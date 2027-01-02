"""Paired, offline policy replay. All execution fixtures are local fakes."""
from __future__ import annotations

from copy import deepcopy
import os
import unittest
from unittest.mock import patch

from mao.errors import SafetyError, ValidationError
from mao.orchestration.automation_io import atomic_json, read_json
from mao.orchestration.benchmark import replay_fallback
from mao.orchestration.fallback import summarize_fallback
from mao.orchestration.schema import digest
from tests import test_workflow_benchmark as fixtures


PASS = ("accepted", "pass")
FAIL = ("verified_fail", "unknown")
FALSE_ACCEPT = ("accepted", "fail")
NO_AUDIT = ("accepted", "unknown")
UNVERIFIED = ("unknown", "pass")


def pair(case, a, b, cost_a=0.1, cost_b=1, trial=0):
    return {"case": case, "trial": trial,
            "A": {"outcome": a[0], "audit": a[1], "workflow_usd": cost_a},
            "B": {"outcome": b[0], "audit": b[1], "workflow_usd": cost_b}}


class FallbackMetricTests(unittest.TestCase):
    def test_reference_cases(self):
        success = pair("one", PASS, PASS)
        rescue = pair("three", FAIL, PASS)
        cases = [
            ([success, pair("two", PASS, PASS), rescue, pair("four", FAIL, FAIL)],
             (4, 2, 1, 0, 0.5, 2, 3, 3, 0.4, 4, 2.4, -1.6)),
            ([pair("one", FALSE_ACCEPT, PASS), pair("two", NO_AUDIT, PASS), pair("three", UNVERIFIED, PASS)],
             (3, 0, 0, 0, None, 0, 3, 0, 0.3, 3, 0.3, -2.7)),
            ([rescue, pair("two", FAIL, NO_AUDIT), pair("five", FAIL, FALSE_ACCEPT), pair("four", FAIL, UNVERIFIED)],
             (4, 4, 1, 2, 0.25, 0, 1, 1, 0.4, 4, 4.4, 0.4)),
            ([success, pair("two", FAIL, PASS, cost_b=None)],
             (2, 1, 1, 0, 1, 1, 2, 2, 0.2, None, None, None)),
            ([pair("one", PASS, PASS, cost_b=None), rescue],
             (2, 1, 1, 0, 1, 1, 2, 2, 0.2, None, 1.2, None)),
        ]
        keys = ("pairs", "triggers", "rescued", "trigger_unknown", "rescue_rate",
                "confirmed_a", "confirmed_b", "confirmed_replay", "usd_a", "usd_b", "usd_replay", "usd_delta_vs_b")
        for pairs, values in cases:
            with self.subTest(expected=values):
                result = summarize_fallback(pairs)
                self.assertEqual({k: result[k] for k in keys}, dict(zip(keys, values)))
                self.assertIsNone(result["case_bootstrap_interval_95"])
                self.assertIsNone(result["usd_experiment"])
                self.assertEqual(result["required_workflows_replay"], len(pairs) + result["triggers"])
                if not result["triggers"]:
                    self.assertEqual(result["status"], "no_verified_failures")
                    self.assertEqual(result["unknown_a"], 2)
                    self.assertEqual(result["false_acceptances_a"], 1)

    def test_missing_first_cost_and_audit_cost_are_independent(self):
        items = [pair("one", FAIL, PASS, cost_a=None), pair("two", PASS, FAIL, cost_a=0)]
        result = summarize_fallback(items)
        self.assertEqual(result["priced_workflows_replay"], 2)
        self.assertAlmostEqual(result["pricing_coverage_replay"], 2 / 3)
        self.assertEqual(result["usd_b"], 2)
        for key in ("usd_a", "usd_replay", "usd_delta_vs_b"):
            self.assertIsNone(result[key])
        free = summarize_fallback([pair("one", PASS, FAIL, cost_a=0, cost_b=0)])
        self.assertEqual(free["usd_replay"], 0)
        self.assertEqual(free["usd_delta_vs_b"], 0)
        self.assertIsNone(free["usd_experiment"])

    def test_controller_acceptance_without_a_label_cannot_confirm_or_trigger(self):
        missing = pair("one", UNVERIFIED, PASS)
        missing["A"]["controller_accepted"] = True
        false_accept = pair("two", ("unknown", "fail"), PASS)
        false_accept["A"]["controller_accepted"] = True
        result = summarize_fallback([missing, false_accept, pair("three", FAIL, NO_AUDIT)])
        self.assertEqual(result["triggers"], 1)
        self.assertEqual(result["confirmed_replay"], 0)
        self.assertEqual(result["false_acceptances_replay"], 1)
        self.assertEqual(result["unknown_reasons_replay"], {"unverified": 1, "audit_unavailable": 1})

    def test_repetitions_stay_together_for_the_bootstrap(self):
        cases = [pair(str(i), PASS, FAIL, trial=t) for i in range(5) for t in (0, 1)]
        result = summarize_fallback(cases)
        self.assertEqual(result["cases"], 5)
        self.assertEqual(result["pairs"], 10)
        self.assertEqual(result["case_bootstrap_interval_95"], [1, 1])
        self.assertIsNone(summarize_fallback(cases[:8])["case_bootstrap_interval_95"])
        cases[0] = pair("0", FAIL, PASS)
        cases[1] = pair("0", FAIL, NO_AUDIT, trial=1)
        cases[2] = pair("1", FALSE_ACCEPT, PASS)
        result = summarize_fallback(cases)
        self.assertEqual(result["trigger_cases"], 1)
        self.assertEqual(result["triggers"], 2)
        self.assertEqual(result["confirmation_rate_delta_vs_b"], 0.6)
        self.assertEqual(result, summarize_fallback(cases[::-1]))

    def test_invalid_or_partial_inputs_are_rejected(self):
        one = pair("one", PASS, PASS)
        for rows in ([], [one, one], [{**one, "trial": 1}], [one, pair("one", FAIL, PASS, trial=1), pair("two", PASS, PASS)],
                     [pair("one", ("failed", "pass"), PASS)], [pair("one", PASS, ("accepted", "maybe"))],
                     [pair("one", PASS, FAIL, cost_a=-1)], [pair("one", FAIL, PASS, cost_b=True)],
                     [pair("one", PASS, FAIL, cost_b=float("nan"))], [{**one, "trial": False}]):
            with self.subTest(rows=rows), self.assertRaises(ValidationError):
                summarize_fallback(rows)


class ReplayInputTests(unittest.TestCase):
    """Keep a real two-trial ledger, including original result and measurement digests."""

    @classmethod
    def setUpClass(cls):
        cls.benchmark = fixtures.BenchmarkTests()
        cls.addClassCleanup(cls.benchmark.doCleanups)
        cls.benchmark.setUp()
        cls.benchmark.pinned_suite("pass")
        cls.report = cls.benchmark.run_suite()
        cls.root = cls.benchmark.root
        cls.directory = cls.root / "comparison"
        cls.path = cls.directory / "benchmark.json"
        cls.original = read_json(cls.path)
        cls.key, cls.other = cls.original["cells"]
        cls.measurement = cls.directory / cls.key / "measurement.json"
        cls.row = read_json(cls.measurement)

    def setUp(self):
        self.suite = deepcopy(self.benchmark.suite)
        self.addCleanup(atomic_json, self.path, self.original)
        self.addCleanup(atomic_json, self.measurement, self.row)

    def replay(self, first="a", second="b"):
        return replay_fallback(self.suite, self.directory, first, second)

    def replace_measurement(self, updated):
        # Recompute the outer digest to exercise the inner identity checks.
        ledger = deepcopy(self.original)
        ledger["cells"][self.key]["measurement_digest"] = digest(updated)
        atomic_json(self.measurement, updated)
        atomic_json(self.path, ledger)

    def test_missing_incomplete_and_foreign_ledgers(self):
        missing = self.root / "absent"
        with self.assertRaises(ValidationError):
            replay_fallback(self.suite, missing, "a", "b")
        self.assertFalse(missing.exists())
        for mutation in ("waiting", "missing", "extra", "location"):
            ledger = deepcopy(self.original)
            if mutation == "waiting":
                ledger["cells"][self.key]["status"] = "waiting"
            if mutation == "missing":
                ledger["cells"].pop(self.key)
            if mutation == "extra":
                ledger["cells"]["extra"] = ledger["cells"][self.key]
            if mutation == "location":
                ledger["identity"]["output_dir"] = "elsewhere"
            atomic_json(self.path, ledger)
            with self.subTest(mutation=mutation), self.assertRaises(ValidationError):
                self.replay()
        atomic_json(self.path, self.original)
        self.suite["auditor"]["timeout_sec"] += 1
        with self.assertRaisesRegex(ValidationError, "suite or location changed"):
            self.replay()

    def test_requires_an_independent_pinned_pair_with_recording(self):
        with patch.dict(os.environ, MAO_TASK_ID="worker"), self.assertRaises(SafetyError):
            self.replay()
        for names in (("a", "a"), ("a", "absent")):
            with self.assertRaisesRegex(ValidationError, "distinct benchmark arms"):
                self.replay(*names)
        for kind, error in (("same_model", "distinct model"), ("unpin", "pinned fixed solo"),
                            ("unrecorded", "record_evidence"), ("recovery", "without recovery")):
            self.suite = deepcopy(self.benchmark.suite)
            case = self.suite["cases"][0]
            if kind == "same_model":
                profiles = self.suite["site"]["capability_profiles"]
                next(item for item in profiles if item["id"] == "worker-b")["model"] = "worker-a"
            if kind == "unpin":
                self.suite["arms"][0].pop("unit_id")
            if kind == "unrecorded":
                case["policy"]["routing"]["record_evidence"] = False
            if kind == "recovery":
                case["contract"]["budget"]["max_replans"] = 1
                case["policy"]["contract_digest"] = digest(case["contract"])
                case["policy"]["recovery"] = {"max_recoveries": 1, "reroute_on": ["QUOTA"]}
            with self.subTest(kind=kind), self.assertRaisesRegex(ValidationError, error):
                self.replay()

    def test_modified_measurements_and_cross_trial_mixups(self):
        atomic_json(self.measurement, {**self.row, "workflow_usd": 100})
        with self.assertRaisesRegex(ValidationError, "measurement changed"):
            self.replay()
        other = read_json(self.directory / self.other / "measurement.json")
        for field, value in (("trial", False), ("arm", other["arm"]), ("case", "different"), ("strategy", "economy"),
                             ("contract_digest", "a" * 64), ("policy_comparison_digest", "b" * 64),
                             ("suite_digest", "c" * 64), ("run_id", other["run_id"]),
                             ("decisions", other["decisions"]), ("worker_usage", other["worker_usage"]),
                             ("worker_attempts", 2), ("runtime_recoveries", 1), ("revisions", 2),
                             ("retired_attempts", 1), ("final_acceptance", "unverified")):
            self.replace_measurement({**self.row, field: value})
            with self.subTest(field=field), self.assertRaises(ValidationError):
                self.replay()

    def test_missing_measurements_and_symlinks_cannot_supply_trials(self):
        original = self.measurement.with_suffix(".backup")
        self.measurement.rename(original)
        with self.assertRaisesRegex(ValidationError, "measurement.json"):
            self.replay()
        self.measurement.symlink_to(original)
        try:
            with self.assertRaisesRegex(ValidationError, "measurement.json"):
                self.replay()
        finally:
            self.measurement.unlink()

    def test_mixed_plans_and_ambiguous_worker_models_are_rejected(self):
        mixed_plan = deepcopy(self.row)
        mixed_plan["decisions"][0]["plan_digest"] = "d" * 64
        self.replace_measurement(mixed_plan)
        with self.assertRaisesRegex(ValidationError, "different plans"):
            self.replay()
        for extra in ({"multiple_models": True}, {"served_model": "unexpected"}, {"cli_version": "2.0.1"}):
            row = deepcopy(self.row)
            row["worker_usage"][0].update(extra)
            self.replace_measurement(row)
            with self.subTest(extra=extra), self.assertRaisesRegex(ValidationError, "Worker usage"):
                self.replay()

    def test_first_attempt_cannot_be_replaced_by_another_target(self):
        other = read_json(self.directory / self.other / "measurement.json")
        for field, value in (("version", 2), ("target", other["first_attempt"]["target"]),
                             ("dispatch_id", None), ("outcome", "verified_fail"), ("cli_version", None)):
            record = {**self.row["first_attempt"], field: value}
            self.replace_measurement({**self.row, "first_attempt": record})
            with self.subTest(field=field), self.assertRaises(ValidationError):
                self.replay()

    def test_refuse_legacy_replay_but_preserve_benchmark_resume(self):
        legacy = {k: v for k, v in self.row.items() if k not in ("first_attempt", "suite_digest", "workflow_usd")}
        self.replace_measurement(legacy)
        with self.assertRaisesRegex(ValidationError, "first-attempt evidence"):
            self.replay()
        with patch("mao.orchestration.benchmark.run_workflow", side_effect=AssertionError), \
             patch("mao.orchestration.benchmark._measure", side_effect=AssertionError):
            result = self.benchmark.run_suite()
        self.assertIn(legacy, result["rows"])
        self.assertEqual(result["paired"], self.report["paired"])
