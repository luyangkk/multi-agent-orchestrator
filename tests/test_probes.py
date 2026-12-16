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
from mao.models import SCHEMA_VERSION
from mao.selector import beta_lower, plan
from tests.test_general_routing import RoutingTest
from tests.test_selector import EXECUTE, REVIEW, add, empty


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean_coordinator_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in ("MAO_DISPATCH_ID", "MAO_TASK_ID", "MAO_LAUNCH_TOKEN"):
        env.pop(key, None)
    return env


def _check_done():
    return {
        "argv": [
            sys.executable,
            "-c",
            "from pathlib import Path; raise SystemExit(not Path('done').exists())",
        ]
    }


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

    def _new_task(self, slug: str | None = None) -> str:
        self._seq += 1
        name = slug or f"pt-{self._seq}"
        brief = self.root / f"{name}.md"
        brief.write_text("# probe brief\n", encoding="utf-8")
        return self.store.create_task("run", name, str(brief))["task_id"]

    def _new_dispatch(self, task_id: str, disp_id: str | None = None, retry_of: str | None = None) -> str:
        self._seq += 1
        did = disp_id or f"pdisp-{self._seq:03d}"
        return self.store.create_dispatch(task_id, dispatch_id=did, retry_of=retry_of)["dispatch_id"]

    def _contract_verify(self, task_id: str, dispatch_id: str, *, pass_check: bool = True) -> dict:
        work = self.root / f"cwork-{dispatch_id}"
        work.mkdir()
        accept = work / "accept.py"
        accept.write_text("sealed", encoding="utf-8")
        spec_path = self._file(
            {"risk": "low", "protected_paths": ["accept.py"], "checks": [_check_done()]},
            f"cspec-{dispatch_id}.json",
        )
        cid = f"c-{dispatch_id}"
        self.cli("contract", "create", "--id", cid, "--task", task_id, "--root", str(work), "--spec-file", spec_path)
        if pass_check:
            (work / "done").touch()
        self.store.record_receipt(dispatch_id, "succeeded", "probe done")
        return self.cli("contract", "verify", cid, "--dispatch", dispatch_id)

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
        tid = self._new_task("freq-1")
        did = self._new_dispatch(tid, "freq-1")
        rec = self.cli(
            "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "prun-freq-1",
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        t0 = datetime.fromisoformat(rec["probe_result"]["evaluated_at"].replace("Z", "+00:00"))

        # 3 days later (< default 7 days) -> not due with next_eligible_at == t0 + 7d.
        too_soon = self.cli("probe", "plan", "--unit", "cheap-writer", "--as-of", _iso(t0 + timedelta(days=3)))
        self.assertTrue(too_soon["eligible"])
        self.assertFalse(too_soon["due"])
        self.assertEqual(too_soon["cases"], [])
        self.assertIn("frequency_cap", too_soon["reasons"])
        self.assertEqual(too_soon["next_eligible_at"], _iso(t0 + timedelta(days=7)))
        # Real write --reserve right now (inside interval) fails with frequency_cap.
        self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--reserve", "--plan-id", "too-soon-res", code=6,
        )
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 0)

        # At exactly 7 days -> due again; --max-cases caps case list.
        due = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--as-of", _iso(t0 + timedelta(days=7)), "--max-cases", "2",
        )
        self.assertTrue(due["due"])
        self.assertEqual(len(due["cases"]), 2)

        # Explicitly requesting more cases than --max-cases fails validation.
        self.cli(
            "probe", "plan", "--unit", "cheap-writer", "--as-of", _iso(t0 + timedelta(days=7)),
            "--max-cases", "1",
            "--case", "mech-csv-normalize-01", "--case", "mech-json-patch-02", code=2,
        )

    def test_duplicate_case_no_sample_increment_evidence_integration_and_no_manual_bypass(self):
        mech_cases = ["mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03"]

        # Run 1: contract-backed first attempts -> quality n=3, s=3.
        run1_disps = []
        for idx, cid in enumerate(mech_cases):
            tid = self._new_task(f"r1-{idx}")
            did = self._new_dispatch(tid, f"r1-{idx}")
            run1_disps.append(did)
            ev = self._contract_verify(tid, did, pass_check=True)
            self.assertEqual(ev["verdict"], "verified")
            rec = self.cli(
                "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                "--case", cid, "--probe-run", "prun-1",
            )
            self.assertFalse(rec["replayed"])
            self.assertFalse(rec["probe_result"]["is_duplicate_case"])
            self.assertIsNotNone(rec["probe_result"]["attribution_id"])

        stats1 = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")
        q1, = stats1["quality"]
        self.assertEqual((q1["n"], q1["s"]), (3, 3))

        exported = self.cli("evidence", "export", "--task-family", "probe_mechanical")
        self.assertEqual(
            exported["evidence"]["cheap-writer"]["default"]["stats"][EXECUTE],
            {"n": 3, "s": 3},
        )

        # Run 2: repeat SAME 3 cases -> recorded & auditable, but MUST NOT increment quality n!
        run2_disps = []
        for idx, cid in enumerate(mech_cases):
            tid = self._new_task(f"r2-{idx}")
            did = self._new_dispatch(tid, f"r2-{idx}")
            run2_disps.append(did)
            self._contract_verify(tid, did, pass_check=True)
            rec = self.cli(
                "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                "--case", cid, "--probe-run", "prun-2",
            )
            self.assertTrue(rec["probe_result"]["is_duplicate_case"])

        # Quality sample n remains 3, with 3 duplicate probes audited in excluded!
        stats2 = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")
        q2, = stats2["quality"]
        self.assertEqual((q2["n"], q2["s"]), (3, 3))
        self.assertEqual(q2["excluded"]["duplicate_probe"], 3)

        # All 6 probe results remain auditable in `probe list`.
        listed = self.cli("probe", "list", "--unit", "cheap-writer")["results"]
        self.assertEqual(len(listed), 6)

        # Manual `evidence record` cannot alter or add extra dimensions on a probe dispatch to bypass dedupe.
        self.cli(
            "evidence", "record", "--dispatch", run2_disps[0], "--unit", "cheap-writer",
            "--task-family", "probe_mechanical", "--role", "author", "--dimension", EXECUTE,
            "--acceptance-version", "manual-bypass-v99", code=5,
        )
        self.cli(
            "evidence", "record", "--dispatch", run2_disps[0], "--unit", "cheap-writer",
            "--task-family", "probe_mechanical", "--role", "author", "--dimension", "coupled_implementation",
            code=5,
        )

    def test_operational_failures_and_retries_never_deduct_quality(self):
        for idx, fclass in enumerate(("INFRA", "QUOTA", "TRUNCATION")):
            tid = self._new_task(f"op-{fclass.lower()}")
            did = self._new_dispatch(tid, f"op-{fclass.lower()}")
            self.store.claim_dispatch_terminal(did, "failed", last_failure=fclass)
            self.store.record_failure(fclass, f"simulated {fclass}", dispatch_id=did)
            rec = self.cli(
                "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                "--case", "mech-csv-normalize-01", "--probe-run", f"prun-op-{idx}",
            )
            self.assertIsNone(rec["probe_result"]["quality_outcome"])
            self.assertEqual(rec["probe_result"]["exclusion_reason"], fclass.lower())

        # Retry dispatch (attempt=2) excluded from quality.
        tid_r = self._new_task("retry-probe")
        did_1 = self._new_dispatch(tid_r, "retry-p1")
        self.store.claim_dispatch_terminal(did_1, "failed", last_failure="first fail")
        did_2 = self._new_dispatch(tid_r, "retry-p2", retry_of=did_1)
        rec_r = self.cli(
            "probe", "record", "--dispatch", did_2, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "prun-retry",
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        self.assertIsNone(rec_r["probe_result"]["quality_outcome"])
        self.assertEqual(rec_r["probe_result"]["exclusion_reason"], "retry")

        stats = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")
        q, = stats["quality"]
        self.assertEqual((q["n"], q["s"]), (0, 0))
        self.assertEqual(q["excluded"]["infra"], 1)
        self.assertEqual(q["excluded"]["quota"], 1)
        self.assertEqual(q["excluded"]["truncation"], 1)
        self.assertEqual(q["excluded"]["retries"], 1)
        # No baseline established from operational/retry runs.
        self.assertEqual(self.cli("probe", "status", "--unit", "cheap-writer")["baselines"], [])

    def test_drift_freeze_snapshot_selector_hard_skip_recovery_and_reset(self):
        mech_cases = ["mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03"]

        def run_set(run_id: str, outcomes: list[str], extra_args: list[str] | None = None):
            last = None
            for idx, (cid, verdict) in enumerate(zip(mech_cases, outcomes)):
                tid = self._new_task(f"{run_id}-{idx}")
                did = self._new_dispatch(tid, f"{run_id}-{idx}")
                last = self.cli(
                    "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                    "--case", cid, "--probe-run", run_id,
                    "--verdict", verdict, "--verdict-source", "independent_review",
                    *(extra_args or []),
                )
            return last

        # Minimum-n guard: min_drift_n=4 on 3-case set does NOT establish/freeze.
        guard_res = run_set("prun-guard", ["verified", "verified", "verified"], ["--min-drift-n", "4"])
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
        tid = self._new_task("guard-t")
        did = self._new_dispatch(tid, "guard-d")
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
        mech_cases = ["mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03"]
        for run_id, verdict in (("p1-base", "verified"), ("p1-deg", "refuted")):
            for idx, cid in enumerate(mech_cases):
                tid = self._new_task(f"{run_id}-{idx}")
                did = self._new_dispatch(tid, f"{run_id}-{idx}")
                self.cli(
                    "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                    "--case", cid, "--probe-run", run_id,
                    "--verdict", verdict, "--verdict-source", "independent_review",
                )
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
        tid_extra = self._new_task("p1-extra")
        did_extra = self._new_dispatch(tid_extra, "p1-extra")
        err_rec = self.cli(
            "probe", "record", "--dispatch", did_extra, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "p1-after",
            "--verdict", "verified", "--verdict-source", "independent_review", code=7,
        )
        self.assertEqual(err_rec["details"]["reason"], "sealed_suite_tampered")

    def test_q1_trusted_clock_on_writes_and_separate_verdict_at(self):
        # --as-of is rejected on --reserve (write path).
        err_asof_res = self.cli(
            "probe", "plan", "--unit", "team-reviewer",
            "--as-of", "2000-01-01T00:00:00Z",
            "--approver", "lu", "--approval-reason", "expired backdate attempt",
            "--approval-expiry", "2000-02-01T00:00:00Z",
            "--reserve", "--plan-id", "q1-backdate", code=2,
        )
        self.assertEqual(err_asof_res["details"]["reason"], "as_of_not_allowed_on_write")
        self.assertEqual(self.store.get_pool("team")["active_units"], 0)

        # --as-of is rejected on probe record (CLI rejects unknown arg -> exit 2; Python API rejects too).
        tid1 = self._new_task("q1-t1")
        did1 = self._new_dispatch(tid1, "q1-d1")
        self.cli(
            "probe", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "q1-r1",
            "--as-of", "2000-01-01T00:00:00Z", code=2,
        )
        with self.assertRaises(probes.ValidationError):
            probes.record_probe_result(
                self.store,
                dispatch_id=did1,
                unit_id="cheap-writer",
                case_id="mech-csv-normalize-01",
                probe_run_id="q1-r1",
                as_of="2000-01-01T00:00:00Z",
            )

        # Historical --verdict-at cannot authorize an expired scarce-pool approval!
        tid2 = self._new_task("q1-t2")
        did2 = self._new_dispatch(tid2, "q1-d2")
        err_exp = self.cli(
            "probe", "record", "--dispatch", did2, "--unit", "team-reviewer",
            "--case", "rev-defect-offbyone-01", "--probe-run", "q1-r2",
            "--verdict", "verified", "--verdict-source", "independent_review",
            "--verdict-at", "2000-01-01T00:00:00Z",
            "--approver", "lu", "--approval-reason", "expired approval",
            "--approval-expiry", "2000-02-01T00:00:00Z", code=6,
        )
        self.assertEqual(err_exp["details"]["reason"], "approval_expired")

        # Valid approval + historical --verdict-at keeps historical verdict_at on dispatch_evidence
        # while using trusted wall-clock for probe_results (so frequency cap is NOT bypassed).
        now = datetime.now(timezone.utc).replace(microsecond=0)
        hist_verdict_at = _iso(now - timedelta(days=10))
        rec = self.cli(
            "probe", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "q1-r3",
            "--verdict", "verified", "--verdict-source", "independent_review",
            "--verdict-at", hist_verdict_at,
        )
        ev_list = self.cli("evidence", "list", "--dispatch", did1)["attributions"]
        self.assertEqual(ev_list[0]["verdict_at"], hist_verdict_at)
        eval_dt = datetime.fromisoformat(rec["probe_result"]["evaluated_at"].replace("Z", "+00:00"))
        self.assertGreaterEqual(eval_dt, now - timedelta(seconds=5))
        # Immediate --reserve must still be blocked by 7-day frequency cap despite 10-day-old verdict_at.
        err_freq = self.cli(
            "probe", "plan", "--unit", "cheap-writer",
            "--reserve", "--plan-id", "q1-freq-block", code=6,
        )
        self.assertEqual(err_freq["details"]["reason"], "frequency_cap")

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
        tid_unp = self._new_task("q2-unplanned")
        did_unp = self._new_dispatch(tid_unp, "q2-unplanned")
        err_case = self.cli(
            "probe", "record", "--dispatch", did_unp, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "prun-one",
            "--verdict", "verified", "--verdict-source", "independent_review", code=5,
        )
        self.assertEqual(err_case["details"]["reason"], "probe_run_mismatch")
        self.assertIn("case_id", err_case["details"]["mismatches"])

        # Recording planned case 1 under prun-one succeeds.
        tid_ok = self._new_task("q2-ok")
        did_ok = self._new_dispatch(tid_ok, "q2-ok")
        self.cli(
            "probe", "record", "--dispatch", did_ok, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "prun-one",
            "--verdict", "verified", "--verdict-source", "independent_review",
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
        tid_unres = self._new_task("q2-unres")
        did_unres = self._new_dispatch(tid_unres, "q2-unres")
        rec_unres = self.cli(
            "probe", "record", "--dispatch", did_unres, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "prun-unreserved",
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        self.assertFalse(rec_unres["replayed"])

    def test_q3_readonly_plan_preview_no_db_creation_or_v10_migration(self):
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

        # 2. Unupgraded v10 DB: read-only plan preview fails clearly and NEVER migrates v10 -> v11.
        v10_dir = self.root / "v10-ro-check"
        v10_dir.mkdir()
        v10_db = v10_dir / "state.db"
        with closing(sqlite3.connect(self.store.db_path)) as src, closing(sqlite3.connect(v10_db)) as dst:
            src.backup(dst)
            dst.executescript(
                """
                DROP TABLE worktree_claims;
                DROP TABLE worktrees;
                DROP TABLE probe_drift_events;
                DROP TABLE probe_baselines;
                DROP TABLE probe_results;
                DROP TABLE probe_runs;
                DROP TABLE probe_suites;
                PRAGMA user_version = 10;
                """
            )
        self.state = v10_dir
        try:
            err_upg = self.cli("probe", "plan", "--unit", "cheap-writer", code=1)
            self.assertEqual(err_upg["details"]["reason"], "upgrade_required")
            with closing(sqlite3.connect(v10_db)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 10)
                tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                self.assertNotIn("probe_suites", tables)
        finally:
            self.state = saved_state

    def test_e1_distinct_dispatch_per_case_supported_dim_and_real_receipt_source(self):
        # 1. One dispatch cannot stand in for multiple cases.
        tid1 = self._new_task("e1-same-disp")
        did1 = self._new_dispatch(tid1, "e1-same-disp")
        self._contract_verify(tid1, did1, pass_check=True)
        self.cli(
            "probe", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "e1-r1",
        )
        err_dup_disp = self.cli(
            "probe", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "e1-r1", code=5,
        )
        self.assertEqual(err_dup_disp["details"]["reason"], "dispatch_already_bound_to_case")

        # 2. Adding a different refuted case onto a duplicate dispatch is rejected; stats stay n=1, s=1.
        tid2 = self._new_task("e1-dup-case")
        did2 = self._new_dispatch(tid2, "e1-dup-case")
        self._contract_verify(tid2, did2, pass_check=True)
        dup_rec = self.cli(
            "probe", "record", "--dispatch", did2, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "e1-r2",
        )
        self.assertTrue(dup_rec["probe_result"]["is_duplicate_case"])
        self.cli(
            "probe", "record", "--dispatch", did2, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "e1-r2",
            "--verdict", "refuted", "--verdict-source", "independent_review", code=5,
        )
        q, = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")["quality"]
        self.assertEqual((q["n"], q["s"]), (1, 1))

        # 3. Mechanical-only unit rejects clean-review case.
        tid3 = self._new_task("e1-wrong-dim")
        did3 = self._new_dispatch(tid3, "e1-wrong-dim")
        self.cli(
            "probe", "record", "--dispatch", did3, "--unit", "cheap-writer",
            "--case", "rev-clean-parse-01", "--probe-run", "e1-r3",
            "--verdict", "verified", "--verdict-source", "independent_review", code=2,
        )

        # 4. --verdict-source receipt requires an actual independently verified receipt.
        tid4 = self._new_task("e1-receipt")
        did4 = self._new_dispatch(tid4, "e1-receipt")
        err_no_rcpt = self.cli(
            "probe", "record", "--dispatch", did4, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "e1-r4",
            "--verdict", "verified", "--verdict-source", "receipt", code=5,
        )
        self.assertEqual(err_no_rcpt["details"]["reason"], "missing_receipt")
        self.store.record_receipt(did4, "succeeded", "unverified receipt")
        err_unver = self.cli(
            "probe", "record", "--dispatch", did4, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "e1-r4",
            "--verdict", "verified", "--verdict-source", "receipt", code=5,
        )
        self.assertEqual(err_unver["details"]["reason"], "unverified_receipt")
        self.store.verify_receipt(did4, status="verified", notes="independently checked")
        rec_ok = self.cli(
            "probe", "record", "--dispatch", did4, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "e1-r4",
            "--verdict", "verified", "--verdict-source", "receipt",
        )
        self.assertEqual(rec_ok["probe_result"]["quality_outcome"], "verified")

    def test_e2_probe_attribution_reserved_and_late_verdict_reconciles(self):
        # 1. Manual evidence record cannot claim mode=probe or probe-* acceptance_version.
        tid1 = self._new_task("e2-manual-probe")
        did1 = self._new_dispatch(tid1, "e2-manual-probe")
        err_mode = self.cli(
            "evidence", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--task-family", "probe_mechanical", "--role", "author", "--dimension", EXECUTE,
            "--mode", "probe", "--verdict", "verified", "--verdict-source", "independent_review",
            code=5,
        )
        self.assertEqual(err_mode["details"]["reason"], "probe_mode_reserved")

        # 2. Pre-existing manual attribution blocks subsequent probe record on same dispatch.
        self.cli(
            "evidence", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--task-family", "probe_mechanical", "--role", "author", "--dimension", EXECUTE,
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        err_pre = self.cli(
            "probe", "record", "--dispatch", did1, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "e2-r1",
            "--verdict", "refuted", "--verdict-source", "independent_review", code=5,
        )
        self.assertEqual(err_pre["details"]["reason"], "existing_manual_attribution")

        # 3. Late verdict on an initially unverified probe dispatch reconciles probe_results & dedupe.
        tid2 = self._new_task("e2-late-1")
        did2 = self._new_dispatch(tid2, "e2-late-1")
        unver = self.cli(
            "probe", "record", "--dispatch", did2, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "e2-r2",
        )
        self.assertIsNone(unver["probe_result"]["quality_outcome"])
        reconciled = self.cli(
            "evidence", "verdict", "--dispatch", did2, "--dimension", EXECUTE,
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        self.assertTrue(reconciled["probe_reconciled"])
        listed = [r for r in self.cli("probe", "list", "--unit", "cheap-writer")["results"] if r["dispatch_id"] == did2]
        self.assertEqual(listed[0]["quality_outcome"], "verified")
        self.assertFalse(listed[0]["is_duplicate_case"])

        # Duplicate late verdict reconciles with is_duplicate_case=True so quality n does not inflate!
        tid3 = self._new_task("e2-late-2")
        did3 = self._new_dispatch(tid3, "e2-late-2")
        self.cli(
            "probe", "record", "--dispatch", did3, "--unit", "cheap-writer",
            "--case", "mech-csv-normalize-01", "--probe-run", "e2-r3",
        )
        self.cli(
            "evidence", "verdict", "--dispatch", did3, "--dimension", EXECUTE,
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        listed_dup = [r for r in self.cli("probe", "list", "--unit", "cheap-writer")["results"] if r["dispatch_id"] == did3]
        self.assertTrue(listed_dup[0]["is_duplicate_case"])
        # Conflicting late verdict on an already-refuted probe dispatch (contract-backed) is rejected!
        tid4 = self._new_task("e2-conflict")
        did4 = self._new_dispatch(tid4, "e2-conflict")
        self._contract_verify(tid4, did4, pass_check=False)
        self.cli(
            "probe", "record", "--dispatch", did4, "--unit", "cheap-writer",
            "--case", "mech-json-patch-02", "--probe-run", "e2-r4",
        )
        err_conf = self.cli(
            "evidence", "verdict", "--dispatch", did4, "--dimension", EXECUTE,
            "--verdict", "verified", "--verdict-source", "independent_review", code=5,
        )
        self.assertEqual(err_conf["details"]["reason"], "probe_verdict_conflict")

    def test_e3_probe_scoring_matches_phase_a_window_on_old_failures(self):
        old_ts = _iso(datetime.now(timezone.utc) - timedelta(days=90))
        mech_cases = ["mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03"]
        for idx, cid in enumerate(mech_cases):
            tid = self._new_task(f"e3-{idx}")
            did = self._new_dispatch(tid, f"e3-{idx}")
            self._contract_verify(tid, did, pass_check=True)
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
        mech_cases = ["mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03"]

        def record_case(run_id: str, cid: str, verdict: str | None, tag: str):
            tid = self._new_task(tag)
            did = self._new_dispatch(tid, tag)
            args = [
                "probe", "record", "--dispatch", did, "--unit", "cheap-writer",
                "--case", cid, "--probe-run", run_id,
            ]
            if verdict is not None:
                args.extend(["--verdict", verdict, "--verdict-source", "independent_review"])
            return self.cli(*args)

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

    def _round2_record(self, run_id, index, verdict=None, **kwargs):
        cases = ("mech-csv-normalize-01", "mech-json-patch-02", "mech-interval-merge-03")
        did = kwargs.pop("dispatch_id", None) or self._new_dispatch(self._new_task())
        if verdict is not None:
            kwargs.setdefault("verdict_source", "independent_review")
        return probes.record_probe_result(
            self.store, dispatch_id=did, unit_id="cheap-writer", case_id=cases[index],
            probe_run_id=run_id, verdict=verdict, **kwargs,
        )

    def _round2_set(self, run_id, verdict, count=3, **kwargs):
        for index in range(count):
            result = self._round2_record(run_id, index, verdict, **kwargs)
        return result["drift"]

    def _round2_verdict(self, dispatch_id, verdict, **kwargs):
        from mao.evidence import record_verdict

        kwargs.setdefault("verdict_source", "independent_review")
        return record_verdict(self.store, dispatch_id=dispatch_id, dimension=EXECUTE,
                              verdict=verdict, **kwargs)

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
        for label in ("direct", "late"):
            with self.subTest(path=label):
                run = f"p1-{label}"
                self._round2_record(run, 0, "verified", **options)
                self._round2_record(run, 1, "verified", **options)
                if label == "late":
                    pending = self._round2_record(run, 2, **options)["probe_result"]
                    finish = lambda: self._round2_verdict(pending["dispatch_id"], "verified")
                else:
                    finish = lambda: self._round2_record(run, 2, "verified", **options)
                with self.assertRaises(SafetyError) as rejected:
                    finish()
                self.assertEqual(rejected.exception.details["reason"], "db_suite_hash_mismatch")
                self.assertEqual(probes.get_probe_status(self.store, unit_id="cheap-writer"), before)

    def test_q2_fresh_reservation_cannot_absorb_unreserved_results(self):
        past = datetime.now(timezone.utc) - timedelta(days=8)
        with mock.patch("mao.probes._trusted_now_utc", return_value=past):
            for index in (1, 2):
                self._round2_record("q2-overlap", index, "verified", verdict_at=_iso(past))
        with self.assertRaises(ConflictError) as rejected:
            probes.plan_probe(self.store, unit_id="cheap-writer", case_ids=["mech-csv-normalize-01"],
                              reserve=True, plan_id="q2-plan", probe_run_id="q2-overlap")
        self.assertEqual(rejected.exception.details["reason"], "probe_run_exists")
        self.assertEqual(self.store.get_pool("cheap")["active_units"], 0)
        self.assertEqual(self._round2_record("q2-overlap", 0, "verified")["drift"]["status"],
                         "baseline_established")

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

    def test_e1_unverified_receipts_cannot_supply_negative_quality(self):
        self._round2_set("e1-base", "verified")
        for index, status in enumerate(("unverified", "internal-only", "unverified")):
            with self.subTest(status=status, late=(index == 2)):
                did = self._new_dispatch(self._new_task())
                self.store.record_receipt(did, "succeeded", "probe done")
                self.store.verify_receipt(did, status=status)
                if index == 2:
                    self._round2_record("e1-bad", index, dispatch_id=did)
                    action = lambda: self._round2_verdict(did, "refuted", verdict_source="receipt")
                else:
                    action = lambda: self._round2_record("e1-bad", index, "refuted",
                                                          dispatch_id=did, verdict_source="receipt")
                with self.assertRaises(ConflictError) as rejected:
                    action()
                self.assertEqual(rejected.exception.details["reason"], "unverified_receipt")
        self.assertEqual(probes.get_probe_status(self.store, stale_only=True), [])

        # A receipt independently verified as failed can support a matching refutation.
        did = self._new_dispatch(self._new_task())
        self.store.record_receipt(did, "failed", "probe check failed")
        self.store.verify_receipt(did, status="verified")
        result = self._round2_record("e1-independent", 0, "refuted", dispatch_id=did, verdict_source="receipt")
        self.assertEqual(result["probe_result"]["quality_outcome"], "refuted")


    def test_e2_resolved_late_verdict_cannot_demote_counted_result(self):
        did = self._new_dispatch(self._new_task())
        self.store.record_receipt(did, "succeeded", "probe done")
        self.store.verify_receipt(did, status="verified")
        self._round2_record("e2-base", 0, dispatch_id=did)
        for index in (1, 2):
            self._round2_record("e2-base", index, "verified")
        with self.assertRaises(ConflictError) as rejected:
            self._round2_verdict(did, "verified", verdict_at=_iso(datetime.now(timezone.utc) - timedelta(days=90)))
        self.assertEqual(rejected.exception.details["reason"], "probe_verdict_conflict")
        with self.assertRaises(ConflictError):
            self._round2_record("e2-base", 0, "refuted")
        row, = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")["quality"]
        self.assertEqual((row["n"], row["s"]), (3, 3))

    def test_e2_late_receipt_verification_uses_probe_deduplication(self):
        task = self._new_task()
        did = self._new_dispatch(task)
        self.store.record_receipt(did, "succeeded", "probe done")
        self._round2_record("e2-first", 0, dispatch_id=did)
        self._round2_record("e2-first", 0, "refuted")
        for verify in (lambda: self.store.verify_receipt(did), lambda: self.store.verify_task(task)):
            with self.assertRaises(ConflictError):
                verify()
            self.assertEqual(self.store.get_receipt(did)["verification_status"], "unverified")
        row, = self.cli("evidence", "stats", "--unit", "cheap-writer", "--task-family", "probe_mechanical")["quality"]
        self.assertEqual((row["n"], row["s"]), (1, 0))

        later_task = self._new_task()
        later = self._new_dispatch(later_task)
        self.store.record_receipt(later, "succeeded", "probe done")
        self._round2_record("e2-later", 0, dispatch_id=later)
        self.store.verify_task(later_task, status="verified")
        with self.store._connect() as conn:
            outcome = conn.execute("SELECT quality_outcome, is_duplicate_case FROM probe_results WHERE dispatch_id = ?",
                                   (later,)).fetchone()
            self.assertEqual(tuple(outcome), ("verified", 1))

    def test_d1_late_freeze_anchors_at_high_water_and_blocks_underway_runs(self):
        now = datetime.now(timezone.utc).replace(microsecond=0)
        with mock.patch("mao.probes._trusted_now_utc", return_value=now):
            probes.plan_probe(self.store, unit_id="cheap-writer", reserve=True, plan_id="d1-plan",
                              probe_run_id="d1-reserved")
            self._round2_set("d1-base", "verified")
            for index in (0, 1):
                self._round2_record("d1-freeze", index, "refuted")
            pending = self._round2_record("d1-freeze", 2)["probe_result"]
            self._round2_record("d1-underway", 0, "verified")
            excluded = self._round2_record("d1-excluded", 0)["probe_result"]
            frozen = self._round2_verdict(pending["dispatch_id"], "refuted", verdict_at=_iso(now))
            self.assertEqual(frozen["drift"]["status"], "drift_frozen")
            with self.store._connect() as conn:
                anchor, = conn.execute("SELECT stale_anchor_result_id FROM probe_baselines").fetchone()
            with self.subTest(check="freeze high-water mark"):
                self.assertEqual(anchor, excluded["probe_result_id"])

            for run, start in (("d1-underway", 1), ("d1-excluded", 0), ("d1-reserved", 0)):
                for index in range(start, 3):
                    drift = self._round2_record(run, index, "verified")["drift"]
                with self.subTest(run=run):
                    self.assertEqual(drift["status"], "ignored_predates_freeze")
            self.assertEqual(self._round2_set("d1-new", "verified")["status"], "drift_cleared_by_probe")

    def test_n1_direct_and_delayed_drift_use_identical_run_policy(self):
        for late in (False, True):
            with self.subTest(late=late):
                version = f"custom-n1-{late}"
                options = {"suite_version": version,
                           "suite_file": self._round2_suite_file(self._round2_custom_suite(version, 2)),
                           "min_drift_n": 2, "pass_rate_drop_threshold": 0.9,
                           "beta_l_drop_threshold": 0.8}
                self.assertEqual(self._round2_set(f"n1-base-{late}", "verified", count=2, **options)["status"],
                                 "baseline_established")
                completion_options = {"suite_version": version, "suite_file": options["suite_file"]}
                for label, first_verdict, expected in (
                    ("tolerated", "verified", ("ok", 2, 1)),
                    ("degraded", "refuted", ("drift_frozen", 2, 0)),
                ):
                    run = f"n1-{label}-{late}"
                    self._round2_record(run, 0, first_verdict, **options)
                    result = self._round2_record(run, 1, None if late else "refuted", **completion_options)
                    if late:
                        result = self._round2_verdict(result["probe_result"]["dispatch_id"], "refuted")
                    drift = result["drift"]
                    self.assertEqual((drift["status"], drift["n"], drift["s"]), expected)
                self.assertEqual(drift["stale_reason"], "pass_rate_drop:1.000>=0.900")

    def test_f1_migrated_draft_run_rejects_completion_with_unknown_policy(self):
        version = "custom-f1"
        options = {
            "suite_version": version,
            "suite_file": self._round2_suite_file(self._round2_custom_suite(version, 2)),
            "min_drift_n": 2,
        }
        self.assertEqual(self._round2_set("f1-base", "verified", count=2, **options)["status"],
                         "baseline_established")
        self._round2_record("f1-late", 0, "refuted", **options)
        pending = self._round2_record("f1-late", 1, **options)["probe_result"]
        self._round2_record("f1-direct", 0, "refuted", **options)
        self.rebuild_draft_table(self.store, "probe_results", "drift_policy_json")
        self.store = MaoStore(self.state)

        for source, complete in (
            ("late", lambda: self._round2_verdict(pending["dispatch_id"], "refuted")),
            ("direct", lambda: self._round2_record("f1-direct", 1, "refuted", **options)),
        ):
            with self.subTest(completion=source):
                with self.assertRaises(ConflictError) as ctx:
                    complete()
                self.assertEqual(ctx.exception.details["reason"], "probe_drift_policy_unknown")

        status, = probes.get_probe_status(self.store, unit_id="cheap-writer", suite_version=version)
        self.assertEqual(status["latest"]["probe_run_id"], "f1-base")
        with self.store._connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT p.quality_outcome, p.drift_policy_json, e.verdict FROM probe_results p "
                "JOIN dispatch_evidence e USING (attribution_id) WHERE p.dispatch_id = ?",
                (pending["dispatch_id"],),
            ).fetchone()[:], (None, None, None))
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM probe_results WHERE probe_run_id = 'f1-direct'"
            ).fetchone()[0], 1)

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
