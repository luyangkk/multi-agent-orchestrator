"""Tests for Batch 5 Deliverable 1: versioned drift probes, quota safety, dedupe, and drift freeze."""

from __future__ import annotations

from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from unittest import mock

from mao import probes
from mao.db import MaoStore
from mao.errors import ConflictError, SafetyError
from mao.selector import plan
from tests.dispatch_fixtures import finish_report
from tests.test_general_routing import RoutingTest
from tests.test_outcome_routing import FIXTURE
from tests.test_selector import EXECUTE, REVIEW, add, empty


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean_coordinator_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in ("MAO_DISPATCH_ID", "MAO_TASK_ID", "MAO_LAUNCH_TOKEN"):
        env.pop(key, None)
    return env



class ProbeSuiteAndPolicyTest(RoutingTest):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, _clean_coordinator_env(), clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.store = MaoStore(self.state)
        self.store.create_run("batch5-probes", run_id="run")
        self._seq = 0
        self._import_site()

    def _file(self, data, name: str) -> str:
        path = self.root / name
        path.write_text(json.dumps(data), encoding="utf-8")
        return str(path)

    def _import_site(self):
        data = empty()
        add(data, "cheap-writer", EXECUTE, pool="cheap")
        add(data, "team-reviewer", REVIEW, pool="team")
        add(data, "senior-reviewer", REVIEW, pool="senior")
        add(data, "research-unit", "verifiable_research", pool="cheap")
        data["site"]["quota_pools"]["cheap"].update(max_lanes=4, per_wave_cap=10, scarcity="low", reserve_floor=0)
        data["site"]["quota_pools"]["team"].update(max_lanes=2, per_wave_cap=4, scarcity="medium", reserve_floor=0)
        data["site"]["quota_pools"]["senior"].update(max_lanes=1, per_wave_cap=2, scarcity="high", reserve_floor=1)
        for item in data["site"]["runtime_nodes"] + data["site"]["capability_profiles"]:
            item["harness"] = "codex"
        self.site_data = data
        self.cli("registry", "import", "--file", self._file(data["site"], "site.json"))

    def test_shipped_suite_hash_and_tamper_fails_closed(self):
        # Offline suite verification creates no DB in a fresh state dir.
        fresh_state = self.root / "offline-state"
        saved_state = self.state
        self.state = fresh_state
        try:
            suite = self.cli("probe", "suite")
            self.assertFalse((fresh_state / "state.db").exists())
        finally:
            self.state = saved_state

        self.assertEqual(suite["suite_version"], "v1")
        self.assertEqual(len(suite["suite_sha256"]), 64)
        self.assertEqual(len(suite["cases"]), 12)
        dims = {c["dimension"] for c in suite["cases"]}
        self.assertEqual(dims, {"mechanical_execution", "defect_recall", "clean_pass", "verifiable_research"})
        # Hidden acceptance details masked unless --include-acceptance is passed.
        self.assertNotIn("check_spec", suite["cases"][0]["acceptance"])
        full = self.cli("probe", "suite", "--include-acceptance")
        self.assertIn("check_spec", full["cases"][0]["acceptance"])

        # Tampered shipped v1 copy fails closed (exit 7).
        tampered = deepcopy(probes._SHIPPED_SUITES["v1"])
        tampered["cases"][0]["prompt"] += " TAMPERED"
        tampered_path = self._file(tampered, "tampered-v1.json")
        err = self.cli("probe", "suite", "--suite-file", tampered_path, code=7)
        self.assertEqual(err["code"], "safety_violation")

        # Custom suite without suite_sha256 fails closed.
        custom = deepcopy(probes._SHIPPED_SUITES["v1"])
        custom["suite_version"] = "custom-v1"
        no_hash_path = self._file(custom, "custom-nohash.json")
        self.cli("probe", "suite", "--suite-file", no_hash_path, code=7)

        # Custom suite with wrong suite_sha256 fails closed.
        bad_hash = dict(custom, suite_sha256="0" * 64)
        bad_hash_path = self._file(bad_hash, "custom-badhash.json")
        self.cli("probe", "suite", "--suite-file", bad_hash_path, code=7)

        # Custom suite with valid canonical suite_sha256 succeeds, wrong --expected-sha256 fails.
        good_sha = probes.compute_suite_hash(custom)
        good_path = self._file(dict(custom, suite_sha256=good_sha), "custom-good.json")
        loaded = self.cli("probe", "suite", "--suite-file", good_path)
        self.assertEqual(loaded["suite_sha256"], good_sha)
        self.cli("probe", "suite", "--suite-file", good_path, "--expected-sha256", "a" * 64, code=7)

    def test_scarcity_refusal_approval_expiry_and_zero_side_effects(self):
        now = datetime.now(timezone.utc).replace(microsecond=0)
        before_dispatches = self.store.list_dispatches()
        before_workers = self.store.list_workers()

        # Low-scarcity pool eligible by default; planning has zero side effects.
        plan_low = self.cli("probe", "plan", "--unit", "cheap-writer", "--as-of", _iso(now))
        self.assertTrue(plan_low["eligible"])
        self.assertTrue(plan_low["due"])
        self.assertEqual(len(plan_low["cases"]), 3)
        self.assertFalse(plan_low["reserved"])
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 0)
        self.assertEqual(self.store.list_dispatches(), before_dispatches)
        self.assertEqual(self.store.list_workers(), before_workers)

        # Medium and high scarcity pools rejected without explicit approval metadata.
        for unit_id in ("team-reviewer", "senior-reviewer"):
            res = self.cli("probe", "plan", "--unit", unit_id, "--as-of", _iso(now))
            self.assertFalse(res["eligible"])
            self.assertFalse(res["due"])
            self.assertEqual(res["cases"], [])
            self.assertIn("scarce_pool_requires_approval", res["reasons"])
            # Opt-in --reserve fails closed with BlockedError (exit 6).
            err = self.cli(
                "probe", "plan", "--unit", unit_id,
                "--reserve", "--plan-id", f"p-{unit_id}", code=6,
            )
            self.assertEqual(err["details"]["reason"], "scarce_pool_requires_approval")

        # Partial approval metadata and secret text rejected (exit 2).
        self.cli("probe", "plan", "--unit", "team-reviewer", "--approver", "lu", code=2)
        self.cli(
            "probe", "plan", "--unit", "team-reviewer", "--as-of", _iso(now),
            "--approver", "lu", "--approval-reason", "api_key=synthetic-secret",
            "--approval-expiry", _iso(now + timedelta(hours=2)), code=2,
        )

        # Expired approval rejected in both read-only plan and --reserve / record.
        expired = self.cli(
            "probe", "plan", "--unit", "team-reviewer", "--as-of", _iso(now),
            "--approver", "lu", "--approval-reason", "blind pair missing recall truth",
            "--approval-expiry", _iso(now - timedelta(minutes=5)),
        )
        self.assertFalse(expired["eligible"])
        self.assertIn("approval_expired", expired["reasons"])
        self.cli(
            "probe", "plan", "--unit", "team-reviewer",
            "--approver", "lu", "--approval-reason", "blind pair missing recall truth",
            "--approval-expiry", _iso(now - timedelta(minutes=5)),
            "--reserve", "--plan-id", "p-exp", code=6,
        )

        # Valid per-case approval on medium pool succeeds read-only AND opt-in --reserve uses pool tx.
        approved_ro = self.cli(
            "probe", "plan", "--unit", "team-reviewer", "--as-of", _iso(now),
            "--case", "rev-defect-offbyone-01", "--case", "rev-clean-parse-01",
            "--approver", "lu", "--approval-reason", "blind recall pair approved",
            "--approval-expiry", _iso(now + timedelta(hours=4)),
        )
        self.assertTrue(approved_ro["eligible"])
        self.assertTrue(approved_ro["due"])
        self.assertEqual(approved_ro["approval"]["scope"], "per_case")
        self.assertEqual(self.store.get_pool("team")["active_units"], 0)

        reserved = self.cli(
            "probe", "plan", "--unit", "team-reviewer",
            "--case", "rev-defect-offbyone-01", "--case", "rev-clean-parse-01",
            "--approver", "lu", "--approval-reason", "blind recall pair approved",
            "--approval-expiry", _iso(now + timedelta(hours=4)),
            "--reserve", "--plan-id", "probe-team-01", "--wave-id", "w-probe",
        )
        self.assertTrue(reserved["reserved"])
        self.assertEqual(reserved["reservation"]["pool_id"], "team")
        self.assertEqual(self.store.get_pool("team")["active_units"], 1)
        self.assertEqual(self.store.list_dispatches(), before_dispatches)

        # Reserve floor protection: senior pool has per_wave_cap=2, reserve_floor=1 -> 1st unit ok, 2nd blocked!
        self.store.reserve_pool("senior", "real-work-1", wave_id="w-sen")
        self.store.release_pool("senior", "real-work-1")
        err_floor = self.cli(
            "probe", "plan", "--unit", "senior-reviewer",
            "--case", "rev-defect-offbyone-01",
            "--approver", "lu", "--approval-reason", "urgent recall pair",
            "--approval-expiry", _iso(now + timedelta(hours=4)),
            "--reserve", "--plan-id", "probe-sen-floor", "--wave-id", "w-sen", code=6,
        )
        self.assertEqual(err_floor["details"]["reason"], "reserve_floor")

    def test_frequency_cap_and_max_cases(self):
        rec = self._round2_record("prun-freq-1", 0, "verified")
        t0 = datetime.fromisoformat(rec["probe_result"]["evaluated_at"].replace("Z", "+00:00"))

        # 3 days later (< default 7 days) -> not due with next_eligible_at == t0 + 7d.
        too_soon = self.cli("probe", "plan", "--unit", "cheap-writer", "--as-of", _iso(t0 + timedelta(days=3)))
        self.assertTrue(too_soon["eligible"])
        self.assertFalse(too_soon["due"])
        self.assertEqual(too_soon["cases"], [])
        self.assertIn("frequency_cap", too_soon["reasons"])
        self.assertEqual(datetime.fromisoformat(too_soon["next_eligible_at"].replace("Z", "+00:00")),
                         t0 + timedelta(days=7))
        # Real write --reserve right now (inside interval) fails with frequency_cap.
        self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--reserve", "--plan-id", "too-soon-res", code=6,
        )
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 0)

        # At exactly 7 days -> due again; --max-cases caps case list.
        due = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--as-of", too_soon["next_eligible_at"], "--max-cases", "2",
        )
        self.assertTrue(due["due"])
        self.assertEqual(len(due["cases"]), 2)

        # Explicitly requesting more cases than --max-cases fails validation.
        self.cli(
            "probe", "plan", "--unit", "cheap-writer", "--as-of", too_soon["next_eligible_at"],
            "--max-cases", "1",
            "--case", "mech-csv-normalize-01", "--case", "mech-json-patch-02", code=2,
        )

    def test_operational_failures_and_retries_never_deduct_quality(self):
        name, case = "operational", "mech-csv-normalize-01"
        for failure in ("INFRA", "QUOTA", "TRUNCATION", "CONTRACT_VIOLATION"):
            run_id = f"{name}-{failure.lower()}"
            dispatch = self._probe_attempt(run_id, case, run_id)
            key = dispatch["dispatch_id"]
            self.store.record_failure(failure, "Fixture operational failure", dispatch_id=key)
            finish_report(self.store, dispatch, verdict="fail")
            result = self._round2_record(run_id, 0, dispatch_id=key)["probe_result"]
            self.assertIsNone(result["quality_outcome"])
            self.assertEqual(result["exclusion_reason"], failure.lower())
            self.store.release_workspace(dispatch["workspace_id"], key, dispatch["generation"])
            retry = self.store.create_dispatch(dispatch["task_id"], retry_of=key)
            finish_report(self.store, retry)
            self.assertEqual(self._round2_record(run_id, 0, dispatch_id=retry["dispatch_id"])["probe_result"][
                "exclusion_reason"], "retry")

    def test_drift_freeze_snapshot_selector_hard_skip_recovery_and_reset(self):
        def run_set(run_id, outcomes, *, min_drift_n=3):
            for index, verdict in enumerate(outcomes):
                result = self._round2_record(run_id, index, verdict, min_drift_n=min_drift_n)
            return result

        # Minimum-n guard: min_drift_n=4 on 3-case set does NOT establish/freeze.
        guard_res = run_set("prun-guard", ["verified", "verified", "verified"], min_drift_n=4)
        self.assertEqual(guard_res["drift"]["status"], "insufficient_n")
        self.assertEqual(self.cli("probe", "status", "--unit", "cheap-writer")["baselines"], [])

        # Run 1: establish baseline 3/3.
        r1 = run_set("prun-base", ["verified", "verified", "verified"])
        self.assertEqual(r1["drift"]["status"], "baseline_established")
        self.assertFalse(r1["drift"]["stale"])

        # Incomplete run (2/3 cases) does NOT trigger drift freeze.
        inc = run_set("prun-inc", ["refuted", "refuted"])
        self.assertFalse(inc["drift"]["complete_set"])
        self.assertEqual(self.cli("probe", "status", "--stale-only")["baselines"], [])

        # Degraded complete run (1/3) -> freezes evidence as stale, baseline stays 3/3 (NO baseline lowering!).
        r_deg = run_set("prun-deg", ["verified", "refuted", "refuted"])
        self.assertEqual(r_deg["drift"]["status"], "drift_frozen")
        self.assertTrue(r_deg["drift"]["stale"])
        st, = self.cli("probe", "status", "--unit", "cheap-writer", "--stale-only")["baselines"]
        self.assertTrue(st["stale"])
        self.assertEqual((st["baseline"]["n"], st["baseline"]["s"]), (3, 3))
        self.assertEqual((st["latest"]["n"], st["latest"]["s"]), (3, 1))
        self.assertIn("pass_rate_drop", st["stale_reason"])

        # Stale visibility in registry snapshot + selector hard-skip (named override CANNOT bypass!).
        l0 = {"agents": {"codex": {"binary_found": True, "version": "1.2.3", "headless_supported": True}}}
        l0_path = self._file(l0, "l0.json")
        inputs = {
            "measurements": self.site_data["measurements"],
            "evidence": {
                "cheap-writer": {"default": {"p90_seconds": 10, "stats": {EXECUTE: {"n": 20, "s": 20}}}},
                "team-reviewer": {
                    "default": {
                        "p90_seconds": 10,
                        "stats": {"defect_recall": {"n": 20, "s": 20}, "clean_pass": {"n": 20, "s": 20}},
                    }
                },
            },
        }
        inputs_path = self._file(inputs, "inputs.json")
        snap = self.cli(
            "registry", "snapshot", "--wave-id", "w1",
            "--preflight", f"local={l0_path}", "--inputs", inputs_path,
        )
        self.assertTrue(snap["stale_evidence"]["cheap-writer"]["default"][EXECUTE]["stale"])

        req = {
            "task_family": "mechanical",
            "risk": "normal",
            "sensitivity": "internal",
            "paths": ["direct-write"],
            "roles": {
                "author": {"dims": {EXECUTE: 0.55}},
                "lead_reviewer": {"dims": {REVIEW: 0.55}},
            },
            "named": {"author": "cheap-writer"},
        }
        frozen_plan = plan(req, "routing-v1", snap)
        self.assertEqual(frozen_plan["status"], "frozen")
        self.assertIsNone(frozen_plan["PICK"])
        # Fail-closed: named override cannot bypass stale evidence (no override approval marker).
        self.assertEqual(frozen_plan["overrides"], [])
        skip_reasons = {
            reason
            for row in frozen_plan["SKIP"]
            if row["unit_id"] == "cheap-writer" and row["role"] == "author"
            for reason in row["reasons"]
        }
        self.assertIn("evidence_stale", skip_reasons)
        self.assertIn(f"evidence_stale:{EXECUTE}", skip_reasons)

        # Subsequent non-degraded complete set clears stale automatically with audit event.
        r_rec = run_set("prun-rec", ["verified", "verified", "verified"])
        self.assertEqual(r_rec["drift"]["status"], "drift_cleared_by_probe")
        self.assertFalse(r_rec["drift"]["stale"])
        snap_ok = self.cli(
            "registry", "snapshot", "--wave-id", "w1",
            "--preflight", f"local={l0_path}", "--inputs", inputs_path,
        )
        self.assertEqual(snap_ok["stale_evidence"], {})
        self.assertEqual(plan(req, "routing-v1", snap_ok)["status"], "planned")

        # Degrade again, then clear via explicit coordinator baseline reset with audit trail.
        run_set("prun-deg2", ["verified", "refuted", "refuted"])
        self.assertEqual(len(self.cli("probe", "status", "--stale-only")["baselines"]), 1)
        reset = self.cli(
            "probe", "reset-baseline", "--unit", "cheap-writer", "--dimension", EXECUTE,
            "--reason", "accepted new baseline after prompt spec review", "--actor", "lu",
        )
        self.assertFalse(reset["cleared"])
        self.assertFalse(reset["baseline"]["stale"])
        self.assertEqual(reset["baseline"]["baseline"]["probe_run_id"], "prun-deg2")
        events = self.cli("probe", "events", "--unit", "cheap-writer")["events"]
        event_types = [e["event_type"] for e in events]
        self.assertIn("baseline_established", event_types)
        self.assertIn("drift_frozen", event_types)
        self.assertIn("drift_cleared_by_probe", event_types)
        self.assertIn("baseline_reset", event_types)

    def test_worker_env_guard_blocks_probe_writes(self):
        did = "current-fixture-dispatch"
        with mock.patch.dict(os.environ, {"MAO_DISPATCH_ID": did}):
            self.cli(
                "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                "--case", "mech-csv-normalize-01", "--probe-run", "prun-w", code=7,
            )
            self.cli(
                "probe", "plan", "--unit", "cheap-writer",
                "--reserve", "--plan-id", "p-w", code=7,
            )
            self.cli(
                "probe", "reset-baseline", "--unit", "cheap-writer",
                "--dimension", EXECUTE, "--reason", "nope", code=7,
            )

    def test_p1_persisted_suite_tamper_rejected_on_reset_and_record(self):
        self._round2_set("p1-base", "verified")
        self._round2_set("p1-deg", "refuted")
        events_before = self.cli("probe", "events", "--unit", "cheap-writer")["events"]

        # Tamper only probe_suites.content_json to retain 1 case while leaving suite_sha256 unchanged.
        tampered_body = deepcopy(probes._SHIPPED_SUITES["v1"])
        tampered_body["cases"] = [tampered_body["cases"][0]]
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute(
                "UPDATE probe_suites SET content_json = ? WHERE suite_version = 'v1'",
                (json.dumps(tampered_body, sort_keys=True, separators=(",", ":")),),
            )
            conn.commit()

        # Reset must fail closed (exit 7) without altering baseline or audit log.
        err = self.cli(
            "probe", "reset-baseline", "--unit", "cheap-writer", "--dimension", EXECUTE,
            "--from-run", "p1-base", "--reason", "attempt tamper reset", code=7,
        )
        self.assertEqual(err["details"]["reason"], "sealed_suite_tampered")
        st, = self.cli("probe", "status", "--unit", "cheap-writer")["baselines"]
        self.assertTrue(st["stale"])
        self.assertEqual(len(self.cli("probe", "events", "--unit", "cheap-writer")["events"]), len(events_before))

        # Recording against a tampered persisted seal also fails closed (exit 7).
        dispatch = self._probe_attempt("p1-extra", "mech-csv-normalize-01", "p1-after")
        finish_report(self.store, dispatch)
        did_extra = dispatch["dispatch_id"]
        err_rec = self.cli(
            "probe", "record", "--dispatch", did_extra, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "p1-after",
            code=7,
        )
        self.assertEqual(err_rec["details"]["reason"], "sealed_suite_tampered")

    def test_q1_record_uses_trusted_clock_and_rejects_manual_verdict_time(self):
        self.cli("probe", "plan", "--unit", "team-reviewer", "--reserve", "--plan-id", "backdate",
                 "--as-of", "2000-01-01T00:00:00Z", code=2)
        run_id, case = "clock-run", "rev-defect-offbyone-01"
        dispatch = self._probe_attempt("clock-case", case, run_id, unit="team-reviewer")
        finish_report(self.store, dispatch)
        args = ("probe", "record", "--dispatch", dispatch["dispatch_id"], "--unit", "team-reviewer",
                "--case", case, "--probe-run", run_id)
        approval = ("--approver", "fixture", "--approval-reason", "One blind case approved")
        expired = self.cli(*args, *approval, "--approval-expiry", "2000-02-01T00:00:00Z", code=6)
        self.assertEqual(expired["details"]["reason"], "approval_expired")
        self.cli(*args, "--verdict-at", "2000-01-01T00:00:00Z", code=2)
        self.cli(*args, "--as-of", "2000-01-01T00:00:00Z", code=2)
        now = datetime.now(timezone.utc)
        rec = self.cli(*args, *approval, "--approval-expiry", _iso(now + timedelta(hours=1)))
        recorded = datetime.fromisoformat(rec["probe_result"]["evaluated_at"].replace("Z", "+00:00"))
        self.assertGreaterEqual(recorded, now)

    def test_q2_reservation_binding_rejects_released_unrelated_and_unplanned_cases(self):
        # 1. Pre-existing unrelated (and released) pool reservation cannot be reused for a probe run.
        self.store.reserve_pool("cheap", "old", wave_id="w1")
        self.store.release_pool("cheap", "old")
        err_unrel = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--reserve", "--plan-id", "old", "--wave-id", "w1", code=5,
        )
        self.assertEqual(err_unrel["details"]["reason"], "plan_id_unrelated_reservation")

        # 2. Reserve a 1-case probe run: exact replay succeeds; mismatched replay and unplanned cases fail.
        r_one = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01",
            "--reserve", "--plan-id", "p-one", "--wave-id", "w1", "--probe-run-id", "prun-one",
        )
        self.assertTrue(r_one["reserved"])
        self.assertFalse(r_one["replayed"])
        self.assertEqual(r_one["probe_run_id"], "prun-one")
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 1)

        r_replay = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01",
            "--reserve", "--plan-id", "p-one", "--wave-id", "w1", "--probe-run-id", "prun-one",
        )
        self.assertTrue(r_replay["reserved"])
        self.assertTrue(r_replay["replayed"])
        self.assertEqual(r_replay["probe_run_id"], "prun-one")
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 1)

        # Mismatched case list on same plan_id rejected.
        err_mis = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--case", "mech-json-patch-02",
            "--reserve", "--plan-id", "p-one", "--wave-id", "w1", code=5,
        )
        self.assertEqual(err_mis["details"]["reason"], "probe_run_reservation_mismatch")

        # Recording unplanned case 2 under 1-case run prun-one is rejected!
        dispatch = self._probe_attempt("q2-unplanned", "mech-json-patch-02", "prun-one")
        finish_report(self.store, dispatch)
        did_unp = dispatch["dispatch_id"]
        err_case = self.cli(
            "probe", "record", "--dispatch", did_unp, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "prun-one",
            code=5,
        )
        self.assertEqual(err_case["details"]["reason"], "probe_run_mismatch")
        self.assertIn("case_id", err_case["details"]["mismatches"])

        # Recording planned case 1 under prun-one succeeds.
        dispatch = self._probe_attempt("q2-ok", "mech-csv-normalize-01", "prun-one")
        finish_report(self.store, dispatch)
        did_ok = dispatch["dispatch_id"]
        self.cli(
            "probe", "record", "--dispatch", did_ok, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "prun-one",
        )

        # Exact replay still works after the run has results and is inside the frequency cap.
        replay_after_record = self.cli(
            "probe", "plan", "--unit", "cheap-writer", "--case", "mech-csv-normalize-01",
            "--reserve", "--plan-id", "p-one", "--wave-id", "w1", "--probe-run-id", "prun-one",
        )
        self.assertTrue(replay_after_record["replayed"])

        # After releasing cheap/p-one, re-planning with --reserve --plan-id p-one is rejected!
        self.store.release_pool("cheap", "p-one")
        err_rel = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01",
            "--reserve", "--plan-id", "p-one", "--wave-id", "w1", "--probe-run-id", "prun-one",
            code=5,
        )
        self.assertEqual(err_rel["details"]["reason"], "reservation_already_released")

        # Unreserved operation (no probe_runs row) still works!
        dispatch = self._probe_attempt("q2-unres", "mech-json-patch-02", "prun-unreserved")
        finish_report(self.store, dispatch)
        did_unres = dispatch["dispatch_id"]
        rec_unres = self.cli(
            "probe", "record", "--dispatch", did_unres, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "prun-unreserved",
        )
        self.assertFalse(rec_unres["replayed"])

    def test_q3_readonly_plan_preview_no_db_creation_or_migration(self):
        # 1. Absent state dir: read-only plan preview fails clearly without creating dir or state.db.
        absent_dir = self.root / "absent-state-dir"
        saved_state = self.state
        self.state = absent_dir
        try:
            err_absent = self.cli("probe", "plan", "--unit", "unknown-unit", code=3)
            self.assertEqual(err_absent["details"]["reason"], "state_not_initialized")
            self.assertFalse(absent_dir.exists())
        finally:
            self.state = saved_state

        # 2. Unupgraded v14 DB: read-only plan preview fails clearly and NEVER migrates v14 -> v16.
        v14_dir = self.root / "v14-ro-check"
        v14_dir.mkdir()
        v14_db = v14_dir / "state.db"
        with closing(sqlite3.connect(self.store.db_path)) as src, closing(sqlite3.connect(v14_db)) as dst:
            src.backup(dst)
            dst.execute("PRAGMA user_version = 14")
            dst.commit()
        self.state = v14_dir
        try:
            err_upg = self.cli("probe", "plan", "--unit", "cheap-writer", code=1)
            self.assertEqual(err_upg["details"]["reason"], "upgrade_required")
            with closing(sqlite3.connect(v14_db)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 14)
        finally:
            self.state = saved_state

        # 3. Pre-v12 legacy DB: read-only plan preview rejects with legacy_dispatch_protocol without mutating DB.
        v10_dir = self.root / "v10-ro-check"
        v10_dir.mkdir()
        v10_db = v10_dir / "state.db"
        with closing(sqlite3.connect(self.store.db_path)) as src, closing(sqlite3.connect(v10_db)) as dst:
            src.backup(dst)
            dst.execute("PRAGMA user_version = 10")
            dst.commit()
        self.state = v10_dir
        try:
            err_legacy = self.cli("probe", "plan", "--unit", "cheap-writer", code=5)
            self.assertEqual(err_legacy["details"]["reason"], "legacy_dispatch_state")
            with closing(sqlite3.connect(v10_db)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 10)
        finally:
            self.state = saved_state

    def test_probe_reuses_only_exact_case_and_unit_binding(self):
        rec = self._round2_record("bound", 0, "verified")["probe_result"]
        key = rec["dispatch_id"]
        with self.assertRaises(ConflictError):
            self._round2_record("bound", 1, dispatch_id=key)
        with self.assertRaises(ConflictError):
            self._round2_record("unrelated", 0, dispatch_id=key)
        err = self.cli(
            "probe", "record", "--dispatch", key, "--unit", "team-reviewer",
            "--case", "mech-csv-normalize-01", "--probe-run", "bound", code=2,
        )
        self.assertIn("does not declare dimension", err["message"])

    def test_e3_probe_scoring_matches_phase_a_window_on_old_failures(self):
        old_ts = _iso(datetime.now(timezone.utc) - timedelta(days=90))
        mech_cases = ["mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03"]
        for idx, cid in enumerate(mech_cases):
            dispatch = self._probe_attempt(f"e3-{idx}", cid, "e3-r1")
            finish_report(self.store, dispatch)
            did = dispatch["dispatch_id"]
            if idx == 0:
                self.store.record_failure("QUALITY", "expired manual quality row", dispatch_id=did)
            elif idx == 1:
                self.store.record_failure("INFRA", "expired infra row", dispatch_id=did)
            if idx in (0, 1):
                with closing(sqlite3.connect(self.store.db_path)) as conn:
                    conn.execute(
                        "UPDATE failure_ledger SET created_at = ? WHERE dispatch_id = ?",
                        (old_ts, did),
                    )
                    conn.commit()
            rec = self.cli(
                "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                "--case", cid, "--probe-run", "e3-r1",
            )
            self.assertEqual(rec["probe_result"]["quality_outcome"], "verified")

        st, = self.cli("probe", "status", "--unit", "cheap-writer")["baselines"]
        self.assertEqual((st["baseline"]["n"], st["baseline"]["s"]), (3, 3))
        q, = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")["quality"]
        self.assertEqual((q["n"], q["s"]), (3, 3))

    def test_d1_drift_eval_once_no_excluded_clear_delayed_older_set_and_post_reset(self):
        mech_cases = ("mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03")

        def record_case(run_id: str, case_id: str, verdict: str | None, tag: str):
            return self._round2_record(run_id, mech_cases.index(case_id), verdict)

        # Start a delayed older set ("prun-old") BEFORE baseline & freeze.
        record_case("prun-old", mech_cases[0], "verified", "d1-old-0")

        # Establish baseline on Run A (3/3) and freeze on Run B (0/3).
        for idx, cid in enumerate(mech_cases):
            record_case("prun-a", cid, "verified", f"d1-a-{idx}")
        for idx, cid in enumerate(mech_cases):
            res_b = record_case("prun-b", cid, "refuted", f"d1-b-{idx}")
        self.assertEqual(res_b["drift"]["status"], "drift_frozen")
        self.assertTrue(res_b["drift"]["stale"])

        # 1. Late excluded/unverified attempt attached to Run A MUST NOT clear freeze!
        late_excl = record_case("prun-a", mech_cases[0], None, "d1-a-unver")
        self.assertEqual(late_excl["drift"]["status"], "not_evaluated")
        st_after_excl, = self.cli("probe", "status", "--unit", "cheap-writer")["baselines"]
        self.assertTrue(st_after_excl["stale"])
        self.assertEqual(st_after_excl["latest"]["probe_run_id"], "prun-b")

        # 2. Completing delayed older set ("prun-old", started before freeze) MUST NOT clear freeze!
        record_case("prun-old", mech_cases[1], "verified", "d1-old-1")
        res_old_done = record_case("prun-old", mech_cases[2], "verified", "d1-old-2")
        self.assertEqual(res_old_done["drift"]["status"], "ignored_predates_freeze")
        self.assertTrue(res_old_done["drift"]["stale"])
        st_after_old, = self.cli("probe", "status", "--unit", "cheap-writer")["baselines"]
        self.assertTrue(st_after_old["stale"])
        self.assertEqual(st_after_old["latest"]["probe_run_id"], "prun-b")

        # 3. A genuinely later complete set ("prun-later", all cases recorded after freeze) DOES clear freeze.
        for idx, cid in enumerate(mech_cases):
            res_later = record_case("prun-later", cid, "verified", f"d1-later-{idx}")
        self.assertEqual(res_later["drift"]["status"], "drift_cleared_by_probe")
        self.assertFalse(res_later["drift"]["stale"])

        # 4. Delayed pre-reset set completing after explicit --clear-baseline MUST NOT re-establish baseline.
        record_case("prun-prereset", mech_cases[0], "verified", "d1-pr-0")
        self.cli(
            "probe", "reset-baseline", "--unit", "cheap-writer", "--dimension", EXECUTE,
            "--clear-baseline", "--reason", "clearing baseline for reset ordering test",
        )
        record_case("prun-prereset", mech_cases[1], "verified", "d1-pr-1")
        res_pr_done = record_case("prun-prereset", mech_cases[2], "verified", "d1-pr-2")
        self.assertEqual(res_pr_done["drift"]["status"], "ignored_predates_reset")
        self.assertEqual(self.cli("probe", "status", "--unit", "cheap-writer")["baselines"], [])

    def test_s1_suite_free_text_secret_rejected_and_duplicate_key_exit7(self):
        # 1. Credential assignment in prompt rejected (exit 7) and never sealed to probe_suites.
        for label, mutate in (
            ("prompt_secret", lambda s: s["cases"][0].__setitem__("prompt", "Use api_key=synthetic-secret-42 to query")),
            ("argv_bearer", lambda s: s["cases"][0]["acceptance"]["check_spec"]["argv"].append("Bearer syntheticToken999")),
            ("desc_url_cred", lambda s: s["cases"][0]["acceptance"].__setitem__("description", "See https://user:secretpass@example.com/spec")),
        ):
            bad = deepcopy(probes._SHIPPED_SUITES["v1"])
            bad["suite_version"] = f"custom-{label}"
            mutate(bad)
            bad_sha = probes.compute_suite_hash(bad)
            bad_path = self._file(dict(bad, suite_sha256=bad_sha), f"bad-{label}.json")
            err = self.cli("probe", "suite", "--suite-file", bad_path, code=7)
            self.assertEqual(err["details"]["reason"], "invalid_suite_schema")
            self.cli("probe", "plan", "--unit", "cheap-writer", "--suite-file", bad_path, code=7)
            with closing(sqlite3.connect(self.store.db_path)) as conn:
                row = conn.execute(
                    "SELECT 1 FROM probe_suites WHERE suite_version = ?", (f"custom-{label}",)
                ).fetchone()
                self.assertIsNone(row)

        # 2. Benign security vocabulary remains permitted.
        benign = deepcopy(probes._SHIPPED_SUITES["v1"])
        benign["suite_version"] = "custom-benign"
        benign["cases"][0]["prompt"] += " Verify authorization flow and token usage count."
        benign_sha = probes.compute_suite_hash(benign)
        benign_path = self._file(dict(benign, suite_sha256=benign_sha), "benign.json")
        ok = self.cli("probe", "suite", "--suite-file", benign_path)
        self.assertEqual(ok["suite_sha256"], benign_sha)

        # 3. Duplicate JSON key fails closed with exit 7 (SafetyError).
        dup_path = self.root / "dup-key-suite.json"
        dup_path.write_text('{"suite_version":"dup","suite_version":"dup2"}', encoding="utf-8")
        err_dup = self.cli("probe", "suite", "--suite-file", str(dup_path), code=7)
        self.assertEqual(err_dup["details"]["reason"], "duplicate_json_key")

    def _probe_attempt(self, name, case_id, probe_run_id, *, unit="cheap-writer", **suite):
        root = self.root / name
        root.mkdir()
        brief = root / "TASK.md"
        brief.write_text("Evaluate the probe fixture.\n", encoding="utf-8")
        task = self.store.create_task("run", name, str(brief))
        spec = probes.render_probe_spec(
            workspace_id=name, unit_id=unit, effort="default", case_id=case_id,
            probe_run_id=probe_run_id, **suite,
        )
        self.store.register_workspace(name, "task_dir", str(root))
        self.store.set_task_spec(task["task_id"], spec)
        return self.store.create_dispatch(task["task_id"])

    def _round2_record(self, run_id, index, verdict=None, **kwargs):
        cases = ("mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03")
        case_id = cases[index]
        did = kwargs.pop("dispatch_id", None)
        if did is None:
            self._seq += 1
            suite = {key: kwargs[key] for key in ("suite_version", "suite_file", "expected_sha256") if key in kwargs}
            dispatch = self._probe_attempt(f"round2-{self._seq}", case_id, run_id, **suite)
            finish_report(self.store, dispatch, verdict={"verified": "pass", "refuted": "fail", None: None}[verdict])
            did = dispatch["dispatch_id"]
        return probes.record_probe_result(
            self.store, dispatch_id=did, unit_id="cheap-writer", case_id=case_id,
            probe_run_id=run_id, **kwargs,
        )

    def _round2_set(self, run_id, verdict, count=3, **kwargs):
        for index in range(count):
            result = self._round2_record(run_id, index, verdict, **kwargs)
        return result["drift"]

    def _start_outcome_probe(self, name, case_id, probe_run_id):
        root = self.root / name
        root.mkdir()
        brief = root / "TASK.md"
        brief.write_text("Write the fixture report.\n", encoding="utf-8")
        binary = self.root / "probe-codex"
        binary.write_text(f"#!{sys.executable}\n" + FIXTURE, encoding="utf-8")
        binary.chmod(0o700)
        self.store.create_run(name, run_id=name)
        task = self.store.create_task(name, name, str(brief), result_file=str(root / "result.md"))
        spec = self.cli("probe", "spec", "--workspace-id", name, "--unit", "cheap-writer",
                        "--case", case_id, "--probe-run", probe_run_id)
        self.store.register_workspace(name, "task_dir", str(root))
        self.store.set_task_spec(task["task_id"], spec)
        dispatch = self.cli(
            "worker", "start", "--task", task["task_id"], "--agent", "codex", "--binary", str(binary),
            "--workspace-id", name, "--wait",
        )["dispatch"]
        args = ("probe", "record", "--dispatch", dispatch["dispatch_id"], "--unit", "cheap-writer",
                "--case", case_id, "--probe-run", probe_run_id)
        return dispatch, args, spec

    def _review_outcome_probe(self, dispatch, verdict):
        dispatch_id = dispatch["dispatch_id"]
        self.cli("outcome", "ingest", dispatch_id)
        self.cli("outcome", "observe", dispatch_id)
        shown = self.cli("outcome", "show", dispatch_id)
        self.cli("outcome", "review", dispatch_id, "--check", "review", "--subject-digest",
                 shown["subject_digest"], "--reviewer", "fixture-reviewer", "--verdict", verdict,
                 "--notes", "Checked the observed fixture report")

    def _finish_outcome_probe(self, dispatch):
        dispatch_id = dispatch["dispatch_id"]
        seal = self.cli("outcome", "show", dispatch_id)["candidate_seal"]
        self.cli("dispatch", "finish", dispatch_id, "--seal", seal, "--notes", "Accepted fixture report")

    def test_outcome_probe_requires_frozen_binding_and_seal_and_deduplicates(self):
        case = "mech-csv-normalize-01"
        dispatch, record, frozen = self._start_outcome_probe("v2-first", case, "v2-first-run")
        key = dispatch["dispatch_id"]
        self.assertEqual(self.store.get_receipt(key)["outcome"], "succeeded")
        self.cli(*record, code=6)
        self.cli(*record, "--verdict", "verified", "--verdict-source", "receipt", code=2)
        self.cli("evidence", "record", "--dispatch", key, "--unit", "cheap-writer",
                 "--task-family", "probe_mechanical", "--role", "author", "--dimension", EXECUTE, code=5)
        self._review_outcome_probe(dispatch, "pass")
        self.cli(*record, code=6)
        changed = deepcopy(frozen)
        changed["probe"]["case_id"] = "mech-json-patch-02"
        self.store.set_task_spec(dispatch["task_id"], changed)
        self._finish_outcome_probe(dispatch)
        wrong_case = tuple("mech-json-patch-02" if arg == case else arg for arg in record)
        self.cli(*wrong_case, code=5)
        first = self.cli(*record)
        self.assertEqual(first["probe_result"]["quality_outcome"], "verified")
        self.assertTrue(self.cli(*record)["replayed"])
        self.cli("evidence", "verdict", "--dispatch", key, "--dimension", EXECUTE, "--verdict", "refuted", code=2)

        repeated, record_repeated, _ = self._start_outcome_probe("v2-repeat", case, "v2-repeat-run")
        self._review_outcome_probe(repeated, "pass")
        self._finish_outcome_probe(repeated)
        self.assertTrue(self.cli(*record_repeated)["probe_result"]["is_duplicate_case"])
        quality, = self.cli("evidence", "stats", "--unit", "cheap-writer")["quality"]
        self.assertEqual((quality["n"], quality["s"], quality["excluded"]["duplicate_probe"]), (1, 1, 1))

    def test_outcome_probe_rejection_needs_failed_independent_review_and_excludes_infra(self):
        case = "mech-csv-normalize-01"
        unreviewed, record_unreviewed, _ = self._start_outcome_probe("unreviewed", case, "unreviewed-run")
        self.cli("dispatch", "reject", unreviewed["dispatch_id"], "--reason", "Coordinator stopped this probe")
        self.assertIsNone(self.cli(*record_unreviewed)["probe_result"]["quality_outcome"])

        infra, record_infra, _ = self._start_outcome_probe("infra", case, "infra-run")
        self._review_outcome_probe(infra, "fail")
        self.store.record_failure("INFRA", "Fixture runtime failure", dispatch_id=infra["dispatch_id"])
        self.cli("dispatch", "reject", infra["dispatch_id"], "--reason", "Runtime failure")
        self.assertEqual(self.cli(*record_infra)["probe_result"]["exclusion_reason"], "infra")

        failed, record_failed, _ = self._start_outcome_probe("failed-review", case, "failed-run")
        self._review_outcome_probe(failed, "fail")
        self.cli(*record_failed, code=6)
        self.cli("dispatch", "reject", failed["dispatch_id"], "--reason", "Report failed the case review")
        result = self.cli(*record_failed)["probe_result"]
        self.assertEqual(result["quality_outcome"], "refuted")
        self.assertFalse(result["is_duplicate_case"])
        stats = self.cli("evidence", "stats", "--unit", "cheap-writer")
        quality, = stats["quality"]
        self.assertEqual((quality["n"], quality["s"], quality["excluded"]["infra"]), (1, 0, 1))
        compliance, = stats["compliance"]
        self.assertEqual((compliance["n"], compliance["s"]), (1, 1))

    def test_delayed_outcome_probe_dispatch_cannot_clear_drift_freeze(self):
        late, record, _ = self._start_outcome_probe("before-freeze", "mech-csv-normalize-01", "late-v2")
        self._review_outcome_probe(late, "pass")
        self._finish_outcome_probe(late)
        self.assertEqual(self._round2_set("base-v2-regression", "verified")["status"], "baseline_established")
        self.assertEqual(self._round2_set("freeze-v2-regression", "refuted")["status"], "drift_frozen")
        self._round2_record("late-v2", 1, "verified")
        self._round2_record("late-v2", 2, "verified")
        result = self.cli(*record)
        self.assertEqual(result["probe_result"]["quality_outcome"], "verified")
        self.assertTrue(result["probe_result"]["is_duplicate_case"])
        self.assertEqual(result["drift"]["status"], "ignored_predates_freeze")
        self.assertTrue(result["drift"]["stale"])

    def _round2_custom_suite(self, version, count=3):
        suite = deepcopy(probes._SHIPPED_SUITES["v1"])
        suite["suite_version"] = version
        suite["cases"] = [case for case in suite["cases"] if case["dimension"] == EXECUTE][:count]
        return suite

    def _round2_suite_file(self, suite):
        return self._file(dict(suite, suite_sha256=probes.compute_suite_hash(suite)),
                          f"{suite['suite_version']}.json")

    def test_p1_changed_custom_digest_cannot_clear_frozen_baseline(self):
        body = self._round2_custom_suite("custom-p1")
        options = {"suite_file": self._round2_suite_file(body), "suite_version": "custom-p1"}
        self.assertEqual(self._round2_set("p1-base", "verified", **options)["status"], "baseline_established")
        self.assertEqual(self._round2_set("p1-freeze", "refuted", **options)["status"], "drift_frozen")
        for case in body["cases"]:
            case["prompt"] += " Use the revised fixture."
        self._round2_suite_file(body)
        with self.store._connect(write=True) as conn:
            conn.execute("UPDATE probe_suites SET suite_sha256 = ?, content_json = ? WHERE suite_version = ?",
                         (probes.compute_suite_hash(body), probes._canonical_json(body), "custom-p1"))
        before = probes.get_probe_status(self.store, unit_id="cheap-writer")
        self._round2_record("p1-fresh", 0, "verified", **options)
        self._round2_record("p1-fresh", 1, "verified", **options)
        with self.assertRaises(SafetyError) as rejected:
            self._round2_record("p1-fresh", 2, "verified", **options)
        self.assertEqual(rejected.exception.details["reason"], "db_suite_hash_mismatch")
        self.assertEqual(probes.get_probe_status(self.store, unit_id="cheap-writer"), before)

    def test_q2_fresh_reservation_cannot_absorb_unreserved_results(self):
        past = datetime.now(timezone.utc) - timedelta(days=8)
        with mock.patch("mao.probes._trusted_now_utc", return_value=past):
            for index in (1, 2):
                self._round2_record("q2-overlap", index)
        with self.assertRaises(ConflictError) as rejected:
            probes.plan_probe(self.store, unit_id="cheap-writer", case_ids=["mech-csv-normalize-01"],
                              reserve=True, plan_id="q2-plan", probe_run_id="q2-overlap")
        self.assertEqual(rejected.exception.details["reason"], "probe_run_exists")
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 0)
        self.assertFalse(self._round2_record("q2-overlap", 0, "verified")["drift"]["complete_set"])

    def test_q3_preview_preserves_state_files_and_reads_committed_wal(self):
        def state_files():
            files = {}
            for path in self.state.iterdir():
                stat = path.stat()
                files[path.name] = (
                    stat.st_size, stat.st_mtime_ns, stat.st_mode, sha256(path.read_bytes()).hexdigest(),
                )
            return files

        # A successful checkpoint puts all committed pages in the main file.
        # Copy it alone so the fixture does not depend on SQLite unlinking its sidecars.
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            self.assertEqual(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone(), (0, 0, 0))
        checkpointed_state = self.root / "checkpointed-state"
        checkpointed_state.mkdir(mode=0o700)
        shutil.copy2(self.store.db_path, checkpointed_state / "state.db")
        with mock.patch.object(self, "state", checkpointed_state):
            for unit, code in (("cheap-writer", 0), ("unknown", 3)):
                with self.subTest(unit=unit):
                    before = state_files()
                    self.assertEqual(set(before), {"state.db"})
                    self.cli("probe", "plan", "--unit", unit, code=code)
                    self.assertEqual(state_files(), before)

        with closing(sqlite3.connect(self.store.db_path)) as writer:
            writer.execute("PRAGMA wal_autocheckpoint = 0")
            writer.execute("UPDATE pool_policies SET scarcity = 'medium' WHERE pool_id = 'cheap'")
            writer.commit()
            writer.execute("UPDATE pool_policies SET scarcity = 'high' WHERE pool_id = 'cheap'")
            before = state_files()
            self.assertGreater(before["state.db-wal"][0], 0)
            plan = self.cli("probe", "plan", "--unit", "cheap-writer")
            self.assertEqual(plan["pool_scarcity"], "medium")
            self.assertIn("scarce_pool_requires_approval", plan["reasons"])
            self.assertEqual(state_files(), before)

    def test_q3_preview_recovers_committed_wal_without_a_shm_file(self):
        detached = self.root / "state-with-wal"
        detached.mkdir()
        with closing(sqlite3.connect(self.store.db_path)) as writer:
            writer.execute("PRAGMA wal_autocheckpoint = 0")
            writer.execute("UPDATE pool_policies SET scarcity = 'medium' WHERE pool_id = 'cheap'")
            writer.commit()
            for name in ("state.db", "state.db-wal"):
                shutil.copyfile(self.state / name, detached / name)
        self.state = detached
        before = {path.name: path.read_bytes() for path in self.state.iterdir()}
        self.assertEqual(self.cli("probe", "plan", "--unit", "cheap-writer")["pool_scarcity"], "medium")
        self.assertEqual({path.name: path.read_bytes() for path in self.state.iterdir()}, before)


    def test_freeze_anchors_reserved_and_underway_runs(self):
        probes.plan_probe(self.store, unit_id="cheap-writer", reserve=True, plan_id="d1-plan",
                          probe_run_id="d1-reserved")
        self._round2_set("d1-base", "verified")
        self._round2_record("d1-underway", 0, "verified")
        self._round2_record("d1-excluded", 0)
        self.assertEqual(self._round2_set("d1-freeze", "refuted")["status"], "drift_frozen")
        for run, start in (("d1-underway", 1), ("d1-excluded", 0), ("d1-reserved", 0)):
            for index in range(start, 3):
                drift = self._round2_record(run, index, "verified")["drift"]
            self.assertEqual(drift["status"], "ignored_predates_freeze")
        self.assertEqual(self._round2_set("d1-new", "verified")["status"], "drift_cleared_by_probe")

    def test_late_case_inherits_the_probe_runs_frozen_thresholds(self):
        version = "custom-policy"
        options = {"suite_version": version,
                   "suite_file": self._round2_suite_file(self._round2_custom_suite(version, 2))}
        policy = dict(min_drift_n=2, pass_rate_drop_threshold=0.9, beta_l_drop_threshold=0.8)
        self.assertEqual(self._round2_set("policy-base", "verified", count=2, **options, **policy)["status"],
                         "baseline_established")
        for run, first, expected in (
            ("tolerated", "verified", ("ok", 2, 1)),
            ("degraded", "refuted", ("drift_frozen", 2, 0)),
        ):
            self._round2_record(run, 0, first, **options, **policy)
            result = self._round2_record(run, 1, "refuted", **options)
            drift = result["drift"]
            self.assertEqual((drift["status"], drift["n"], drift["s"]), expected)

    def test_migrated_draft_run_rejects_completion_with_unknown_policy(self):
        version = "custom-f1"
        options = {"suite_version": version, "min_drift_n": 2,
                   "suite_file": self._round2_suite_file(self._round2_custom_suite(version, 2))}
        self.assertEqual(self._round2_set("f1-base", "verified", count=2, **options)["status"],
                         "baseline_established")
        self._round2_record("f1-direct", 0, "refuted", **options)
        with self.store._connect(write=True) as conn:
            conn.execute("UPDATE probe_results SET drift_policy_json = NULL WHERE probe_run_id = 'f1-direct'")
        with self.assertRaises(ConflictError) as error:
            self._round2_record("f1-direct", 1, "refuted", **options)
        self.assertEqual(error.exception.details["reason"], "probe_drift_policy_unknown")
        status, = probes.get_probe_status(self.store, unit_id="cheap-writer", suite_version=version)
        self.assertEqual(status["latest"]["probe_run_id"], "f1-base")

    def test_s1_custom_suite_credential_forms_are_rejected_without_echo_or_seal(self):
        secret = "fixtureCredential42"
        variants = (
            ("quoted", lambda c: c.update(prompt=json.dumps({"api_key": secret}))),
            ("env", lambda c: c.update(prompt=f"MY_API_KEY={secret}")),
            ("url", lambda c: c.update(prompt=f"Visit https://:{secret}@example.com/spec")),
            ("argv", lambda c: c["acceptance"]["check_spec"]["argv"].extend(["--api-key", secret])),
            ("secret_key", lambda c: c.update(prompt="secret_key = hunter2x")),
            ("split_flag", lambda c: c.update(prompt="Run check --token hunter2x")),
            ("password_is", lambda c: c["acceptance"].update(description="The password is hunter2x")),
        )
        for label, mutate in variants:
            with self.subTest(form=label):
                suite = self._round2_custom_suite(f"custom-s1-{label}")
                mutate(suite["cases"][0])
                path = self._round2_suite_file(suite)
                err = self.cli("probe", "plan", "--unit", "cheap-writer", "--suite-file", path,
                               "--include-acceptance", "--reserve", "--plan-id", f"s1-{label}", code=7)
                self.assertEqual(err["details"]["reason"], "invalid_suite_schema")
                self.assertNotIn(secret, json.dumps(err))
                self.assertNotIn("hunter2x", json.dumps(err))
                with self.store._connect() as conn:
                    self.assertIsNone(conn.execute("SELECT content_json FROM probe_suites WHERE suite_version = ?",
                                                  (suite["suite_version"],)).fetchone())

    def test_m1_benign_password_and_flag_prose_can_be_sealed(self):
        suite = self._round2_custom_suite("custom-m1-benign")
        suite["cases"][0]["prompt"] += (
            " The password is required and is stored securely. Use --token only for the live check."
            " A password is case-sensitive. See --token and --help for usage."
        )
        path = self._round2_suite_file(suite)
        self.cli("probe", "plan", "--unit", "cheap-writer", "--suite-file", path,
                 "--include-acceptance", "--reserve", "--plan-id", "m1-benign")
        with self.store._connect() as conn:
            self.assertIsNotNone(conn.execute("SELECT content_json FROM probe_suites WHERE suite_version = ?",
                                             (suite["suite_version"],)).fetchone())

    def test_s1_malformed_digest_is_not_echoed(self):
        suite = self._round2_custom_suite("custom-s1-digest")
        secret = "fixtureCredential42"
        path = self._file(dict(suite, suite_sha256=f"MY_API_KEY={secret}"), "bad-digest.json")
        err = self.cli("probe", "suite", "--suite-file", path, code=7)
        self.assertEqual(err["details"]["reason"], "suite_hash_mismatch")
        self.assertNotIn(secret, json.dumps(err))

    def test_c1_packaged_probe_suite_loads_outside_repo_checkout(self):
        # Verify packaged resource and repo-root probes/ file stay in sync.
        repo_root = Path(__file__).resolve().parent.parent
        pkg_json = json.loads((repo_root / "mao" / "data" / "probe-suite-v1.json").read_text(encoding="utf-8"))
        root_json = json.loads((repo_root / "probes" / "probe-suite-v1.json").read_text(encoding="utf-8"))
        self.assertEqual(pkg_json, root_json)

        # Smoke test outside the repository checkout: copy ONLY mao/ (no top-level probes/).
        isolated = self.root / "isolated-pkg"
        shutil.copytree(repo_root / "mao", isolated / "mao")
        self.assertFalse((isolated / "probes").exists())
        env = dict(os.environ)
        env["PYTHONPATH"] = str(isolated)
        proc = subprocess.run(
            [sys.executable, "-B", "-m", "mao", "probe", "suite", "--json"],
            cwd=str(isolated),
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        data = json.loads(proc.stdout)
        self.assertEqual(data["suite_version"], "v1")
        self.assertEqual(len(data["cases"]), 12)
        self.assertEqual(
            data["suite_sha256"],
            "f318ac753a6f8c757b352e378e1305bde21fb250677b007be5e101aaafa7f899",
        )
