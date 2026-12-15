"""Routing invariants use only frozen JSON data and disposable state."""

from __future__ import annotations

from contextlib import redirect_stdout
from copy import deepcopy
import hashlib
import io
import json
import unittest
from unittest import mock

from mao.cli import main
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.routing_data import DIRECT, PATCH
from mao.selector import beta_lower, plan
from tests.test_general_routing import RoutingTest


BUILD = "coupled_implementation"
REVIEW = "adversarial_review"
JUDGE = "adjudication"
EXECUTE = "mechanical_execution"
NOW = "2026-12-15T12:00:00Z"
PASS = {"n": 20, "s": 20}


def requirement():
    return {
        "task_family": "build", "risk": "normal", "sensitivity": "internal",
        "paths": [DIRECT], "roles": {
            "author": {"dims": {BUILD: 0.55}},
            "lead_reviewer": {"dims": {REVIEW: 0.55}},
        },
    }


def empty():
    return {
        "as_of": NOW, "wave_id": "w", "reports": {}, "measurements": {}, "usage": {}, "evidence": {},
        "site": {"capability_profiles": [], "runtime_nodes": [], "quota_pools": {}, "agents": []},
    }


def add(data, key, *dims, pool=None, principal=None, family=None, score=3, tiers=None):
    site = data["site"]
    pool = pool or key
    site["quota_pools"].setdefault(pool, {"max_lanes": 1, "per_wave_cap": 1, "scarcity": "low"})
    data["usage"].setdefault(pool, {"active_units": 0, "wave_used": 0, "cooldown_until": None})
    site["capability_profiles"].append({
        "id": key, "harness": "example", "model": key, "family": family or key, "dims": list(dims),
        "priors": {d: {"score": score, "confidence": 1, "timestamp": NOW, "source": "test"} for d in dims},
    })
    access = {"permission": "write", "tools": {"files": "enforced", "shell": "enforced", "isolation": "enforced"}}
    site["runtime_nodes"].append(dict(deepcopy(access), id=key, host="local", harness="example",
                                      headless_ok=True, sensitivity="internal"))
    data["measurements"][key] = access
    data["reports"][key] = {"binary_found": True, "headless_supported": True, "version": "1.0"}
    unit = {"id": key, "principal_id": principal or key, "pool_id": pool, "node_id": key, "profile_id": key}
    if tiers:
        unit["effort_tiers"] = tiers
    site["agents"].append(unit)
    metrics = set(dims)
    if REVIEW in metrics:
        metrics.remove(REVIEW)
        metrics.update(("defect_recall", "clean_pass"))
    data["evidence"][key] = {
        (tiers or ["default"])[0]: {"stats": {metric: PASS.copy() for metric in sorted(metrics)}, "p90_seconds": 5}
    }


def pair():
    data = empty()
    add(data, "a", BUILD)
    add(data, "b", REVIEW)
    return data


def skipped(result, key, role):
    return {reason for row in result["SKIP"] if row["unit_id"] == key and row["role"] == role
            for reason in row["reasons"]}


def reverse_keys(value):
    if isinstance(value, dict):
        return {k: reverse_keys(value[k]) for k in reversed(value)}
    if isinstance(value, list):
        return list(map(reverse_keys, value))
    return value


class SelectorTest(unittest.TestCase):
    def setUp(self):
        self.req = requirement()
        self.data = pair()

    def result(self):
        return plan(self.req, "v1", self.data)

    def test_beta_recomputation_and_risk_thresholds(self):
        for n, s, lower, risk, passed in (
            (5, 4, .490, "normal", False), (10, 9, .690, "high", False), (14, 13, .764, "high", True),
        ):
            self.assertAlmostEqual(beta_lower(n, s), lower, delta=.0005)
            self.req["risk"] = risk
            self.data["evidence"]["a"]["default"]["stats"][BUILD] = {"n": n, "s": s}
            self.assertEqual(self.result()["status"], "planned" if passed else "frozen")
        self.assertAlmostEqual(beta_lower(0, 0), .1)
        self.assertAlmostEqual(beta_lower(10000, 10000), .1 ** (1 / 10001))
        self.assertAlmostEqual(beta_lower(10000, 0), 1 - .9 ** (1 / 10001))

    def test_unique_reviewer_and_principal_alias_preserved(self):
        self.data = empty()
        add(self.data, "first", BUILD, REVIEW)
        add(self.data, "alias", BUILD, principal="first")
        frozen = self.result()
        self.assertEqual(frozen["status"], "frozen")
        self.assertIsNone(frozen["PICK"])
        self.assertIn("role_conflict", skipped(frozen, "alias", "author"))
        add(self.data, "last", BUILD)
        result = self.result()
        self.assertEqual(result["PICK"]["roles"]["author"]["unit_id"], "last")
        self.assertEqual(result["PICK"]["roles"]["lead_reviewer"]["unit_id"], "first")
        self.assertEqual(result["NEXT"], [])

    def test_mrv_tie_backtracks_and_protects_adjudicator(self):
        self.req["roles"]["adjudicator"] = {"dims": {JUDGE: .55}}
        self.data = empty()
        add(self.data, "a", BUILD, REVIEW)
        add(self.data, "b", REVIEW, JUDGE)
        add(self.data, "c", JUDGE, principal="a")
        add(self.data, "z", BUILD)
        for combo in [self.result()["PICK"], *self.result()["NEXT"]]:
            self.assertEqual(combo["authors"], ["z"])
            self.assertEqual(len({item["principal_id"] for item in combo["roles"].values()}), 3)
        self.req["independence"] = {"authors": ["a"]}
        self.assertEqual(self.result()["status"], "frozen")

    def test_delivery_and_split_review_block_authority_even_with_strong_prior(self):
        stats = self.data["evidence"]["b"]["default"]["stats"]
        for metric in ("clean_pass", "defect_recall", "delivery"):
            stats[metric] = {"n": 5, "s": 4}
            self.assertEqual(self.result()["status"], "frozen")
            stats[metric] = PASS.copy()
        self.req["roles"]["lead_reviewer"]["dims"][REVIEW] = .95
        self.assertEqual(self.result()["status"], "frozen")

    def test_truncated_or_unverified_stats_cannot_contribute(self):
        for mark in ({"failure_class": "TRUNCATION"}, {"verdict": "unverified"}, {"verified": False}):
            self.data["evidence"]["a"]["default"]["stats"][BUILD] = dict(PASS, **mark)
            result = self.result()
            self.assertEqual(result["status"], "frozen")
            failed = next(row for row in result["SKIP"] if row["role"] == "author" and row["unit_id"] == "a")
            self.assertEqual(failed["failed_gates"][BUILD]["n"], 0)

    def test_zero_sample_prior_only_shadow_never_author_reviewer_or_judge(self):
        self.req["roles"]["adjudicator"] = {"dims": {JUDGE: .5}}
        add(self.data, "c", JUDGE)
        for key, score in (("cold", 5), ("spare", 2)):
            add(self.data, key, BUILD, REVIEW, JUDGE, score=score)
            del self.data["evidence"][key]
        result = self.result()
        self.assertEqual(result["feasible_count"], 1)
        shadow = result["shadow"]
        self.assertEqual(shadow["unit_id"], "cold")
        self.assertEqual(shadow["role"], "shadow_checker")
        self.assertFalse(shadow["blocking"] or shadow["can_sign"])
        self.assertEqual((shadow["no_first_artifact_seconds"], shadow["no_receipt_seconds"]), (360, 600))
        self.data["usage"]["cold"]["active_units"] = 1
        self.assertEqual(self.result()["shadow"]["unit_id"], "spare")
        self.data["usage"]["spare"]["wave_used"] = 1
        self.assertIsNone(self.result()["shadow"])

    def test_delivery_shadow_and_no_double_use_of_last_unit(self):
        add(self.data, "below", REVIEW, pool="a")
        self.data["evidence"]["below"]["default"]["stats"]["delivery"] = {"n": 1, "s": 0}
        self.assertIsNone(self.result()["shadow"])
        self.data["site"]["quota_pools"]["a"].update(max_lanes=2, per_wave_cap=2)
        self.assertEqual(self.result()["shadow"]["unit_id"], "below")
        self.assertEqual(self.result()["feasible_count"], 1)
        self.data["evidence"]["below"]["default"]["stats"]["delivery"] = PASS.copy()
        self.assertEqual(self.result()["feasible_count"], 2)

    def test_shadow_is_excluded_from_serial_deadline_but_not_independence(self):
        add(self.data, "cold", REVIEW)
        self.data["evidence"]["cold"]["default"]["stats"]["defect_recall"] = {"n": 0, "s": 0}
        self.data["evidence"]["a"]["default"]["p90_seconds"] = 300
        self.data["evidence"]["b"]["default"]["p90_seconds"] = 250
        self.data["evidence"]["cold"]["default"]["p90_seconds"] = 180
        self.req["deadline_seconds"] = 600
        result = self.result()
        self.assertEqual(result["status"], "planned")
        self.assertEqual(result["PICK"]["p90_seconds"], 550)
        self.assertEqual(result["shadow"]["unit_id"], "cold")
        self.assertEqual(result["shadow"]["no_first_artifact_seconds"], 360)
        self.assertEqual(result["shadow"]["no_receipt_seconds"], 600)

        self.data["site"]["agents"][2]["principal_id"] = "a"
        self.assertIsNone(self.result()["shadow"])

    def test_planned_pick_clears_stale_overrides_but_frozen_miss_retains_them(self):
        self.req["named"] = {"lead_reviewer": "b"}
        tiers = self.data["evidence"]["b"]
        tiers["bad"] = tiers.pop("default")
        tiers["good"] = deepcopy(tiers["bad"])
        tiers["bad"]["stats"]["defect_recall"] = {"n": 0, "s": 0}
        self.data["site"]["agents"][1]["effort_tiers"] = ["bad", "good"]

        result = self.result()
        self.assertEqual(result["status"], "planned")
        self.assertEqual(result["PICK"]["roles"]["lead_reviewer"]["effort"], "good")
        self.assertEqual(result["overrides"], [])

        tiers["good"]["stats"]["defect_recall"] = {"n": 0, "s": 0}
        frozen = self.result()
        self.assertEqual(frozen["status"], "frozen")
        self.assertIsNone(frozen["PICK"])
        self.assertTrue(any(row["effort"] == "bad" and
                            row["status"] == "override_requires_approval"
                            for row in frozen["overrides"]))

    def test_named_never_bypasses_permission_sensitivity_or_independence(self):
        self.req["named"] = {"lead_reviewer": "b"}
        self.data["evidence"]["b"] = {}
        result = self.result()
        self.assertEqual(result["status"], "frozen")
        self.assertIsNone(result["PICK"])
        marker, = result["overrides"]
        self.assertEqual(marker["status"], "override_requires_approval")
        for field in ("approver", "reason", "expiry"):
            self.assertIn(field, marker["required_fields"])
            self.assertIsNone(marker[field])
        self.data["measurements"]["b"]["permission"] = "none"
        self.assertFalse(self.result()["overrides"])
        self.data["measurements"]["b"]["permission"] = "read"
        self.req["sensitivity"] = "restricted"
        self.assertFalse(self.result()["overrides"])
        self.assertIn("sensitivity", skipped(self.result(), "b", "lead_reviewer"))
        self.req["sensitivity"] = "internal"
        self.data["site"]["agents"][1]["principal_id"] = "a"
        self.assertFalse(self.result()["overrides"])
        self.data["evidence"]["b"] = pair()["evidence"]["b"]
        self.assertEqual(self.result()["status"], "frozen")

    def test_family_disjointness_and_prior_authors(self):
        self.req["independence"] = {"different_family": True, "authors": ["old"], "author_families": ["f"]}
        self.assertEqual(self.result()["PICK"]["authors"], ["a", "old"])
        self.data["site"]["capability_profiles"][1]["family"] = "a"
        self.assertEqual(self.result()["status"], "frozen")
        self.data["site"]["capability_profiles"][1]["family"] = "f"
        self.assertIn("family_conflict", skipped(self.result(), "b", "lead_reviewer"))

    def test_physical_skip_reasons_and_cumulative_deadline(self):
        self.req["named"] = {"author": "a"}
        self.req["deadline_seconds"] = 9
        self.assertEqual(self.result()["status"], "frozen")
        self.assertTrue(any("deadline_p90" in row["reasons"] for row in self.result()["SKIP"]))
        self.req["deadline_seconds"] = 10
        self.assertEqual(self.result()["PICK"]["p90_seconds"], 10)
        self.data["usage"]["a"].update(active_units=1, wave_used=1, cooldown_until="2026-12-16T00:00:00Z")
        self.data["reports"]["a"]["binary_found"] = False
        self.assertTrue({"not_ready", "lane_full", "cooldown", "wave_cap"} <= skipped(self.result(), "a", "author"))
        self.assertFalse(self.result()["overrides"])
        self.data["usage"]["a"].update(active_units=0, wave_used=0, cooldown_until=NOW)
        self.data["reports"]["a"]["binary_found"] = True
        self.data["measurements"]["a"]["tools"]["files"] = "advisory"
        self.assertIn("advisory_not_enforced:files", skipped(self.result(), "a", "author"))
        self.req["roles"]["author"]["tools"] = {"files": "advisory"}
        self.assertEqual(self.result()["status"], "planned")

    def test_patch_keeps_author_and_requires_separate_isolated_principal(self):
        self.req["paths"].append(PATCH)
        self.data["measurements"]["a"]["permission"] = "read"
        add(self.data, "x", EXECUTE, principal="a")
        self.assertEqual(self.result()["status"], "frozen")
        self.data["site"]["agents"][2]["principal_id"] = "x"
        pick = self.result()["PICK"]
        self.assertEqual(pick["path"], PATCH)
        self.assertEqual(pick["authors"], ["a"])
        self.assertEqual(pick["roles"]["executor"]["principal_id"], "x")
        self.data["measurements"]["x"]["tools"]["isolation"] = "advisory"
        self.assertEqual(self.result()["status"], "frozen")
        self.assertIn("advisory_not_enforced:isolation", skipped(self.result(), "x", "executor"))

    def test_gate_margin_cost_and_effort_evidence_are_joint(self):
        self.data["evidence"]["a"]["default"]["stats"][BUILD] = {"n": 14, "s": 13}
        add(self.data, "premium", BUILD, tiers=["base", "high"])
        self.data["site"]["quota_pools"]["premium"]["scarcity"] = "high"
        self.assertEqual(self.result()["PICK"]["roles"]["author"]["unit_id"], "a")
        self.req["risk"] = "high"
        result = self.result()
        self.assertEqual(result["PICK"]["roles"]["author"]["effort"], "base")
        self.assertEqual(result["PICK"]["scarce_units"], 1)
        self.assertEqual(len(result["NEXT"]), 1)
        premium = self.data["evidence"]["premium"]
        premium["base"]["stats"]["delivery"] = {"n": 10, "s": 9}
        self.assertEqual(self.result()["PICK"]["scarce_units"], 0)
        premium["high"] = deepcopy(premium["base"])
        premium["high"]["stats"]["delivery"] = PASS.copy()
        self.assertEqual(self.result()["PICK"]["roles"]["author"]["effort"], "high")

    def test_invalid_threshold_counts_and_unrecognized_override_fail_closed(self):
        for value in (-1, True, 1.5, float("nan")):
            self.req["roles"]["author"]["dims"][BUILD] = value
            with self.assertRaises(ValidationError):
                self.result()
        self.req = requirement()
        self.req["named"] = {"author": {"unit_id": "a", "approved": True}}
        with self.assertRaises(ValidationError):
            self.result()
        self.req = requirement()
        self.data["evidence"]["a"]["default"]["stats"][BUILD] = {"n": 2, "s": 3}
        with self.assertRaises(ValidationError):
            self.result()

    def test_pure_replay_and_stable_tie_break(self):
        add(self.data, "aaa", BUILD)
        add(self.data, "review", REVIEW)
        original = deepcopy((self.req, self.data))
        first = self.result()
        self.assertEqual(first, self.result())
        self.assertEqual(first, plan(reverse_keys(self.req), "v1", reverse_keys(self.data)))
        self.assertEqual((self.req, self.data), original)
        self.assertEqual(first["PICK"]["roles"]["author"]["unit_id"], "a")
        encoded = json.dumps(self.data, sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(first["snapshot_sha256"], hashlib.sha256(encoded).hexdigest())


class ReplayTest(RoutingTest):
    def test_cli_byte_identical_key_shuffle_and_no_db(self):
        req, snap = self.root / "req.json", self.root / "snapshot.json"
        outputs = []
        for order in (lambda x: x, lambda x: x, reverse_keys):
            req.write_text(json.dumps(order(requirement())))
            snap.write_text(json.dumps(order(pair())))
            out = io.StringIO()
            with redirect_stdout(out), mock.patch("mao.cli.MaoStore", side_effect=AssertionError):
                self.assertEqual(main(["plan", "--requirement", str(req), "--snapshot", str(snap),
                                       "--strategy-version", "v1", "--json"]), 0)
            outputs.append(out.getvalue())
        self.assertEqual(len(set(outputs)), 1)
        self.assertEqual(json.loads(outputs[0]), plan(requirement(), "v1", pair()))

    def test_one_reservation_per_pool_on_last_unit_and_replay(self):
        data = empty()
        add(data, "a", BUILD, pool="shared")
        add(data, "b", REVIEW, pool="shared")
        store = MaoStore(self.state)
        store.create_pool("shared", 1, per_wave_cap=1)
        pick = plan(requirement(), "v1", data)["PICK"]
        reservation, = pick["reservations"]
        self.assertEqual(reservation["units"], 1)
        self.assertEqual(store.get_pool("shared")["active_units"], 0)
        self.assertFalse(store.reserve_pool(plan_id="plan", **reservation)["replayed"])
        self.assertTrue(store.reserve_pool(plan_id="plan", **reservation)["replayed"])
        self.assertEqual(store.get_pool("shared")["active_units"], 1)
