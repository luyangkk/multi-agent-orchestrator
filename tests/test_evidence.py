"""Posterior evidence aggregation, Batch 3 export e2e, shadow comparisons, and v10 migration tests."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from unittest import mock

from mao import evidence as evidence_mod, registry, routing_data
from mao.db import MaoStore
from mao.errors import ConflictError, ValidationError
from mao.selector import beta_lower, plan
from tests.dispatch_fixtures import claim_receipt, finish_report, new_dispatch
from tests.test_general_routing import RoutingTest
from tests.test_selector import BUILD, EXECUTE, JUDGE, REVIEW, add, empty, requirement


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class _EvidenceBase(RoutingTest):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, {"PATH": os.defpath}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.store = MaoStore(self.state)
        self.store.create_run("batch4", run_id="run")
        self._seq = 0

    def _file(self, data, name: str) -> str:
        path = self.root / name
        path.write_text(json.dumps(data), encoding="utf-8")
        return str(path)

    def _new_task(self, slug: str | None = None) -> str:
        self._seq += 1
        name = slug or f"t{self._seq}"
        workspace = self.root / name
        workspace.mkdir()
        brief = workspace / "TASK.md"
        brief.write_text("# brief\n", encoding="utf-8")
        return self.store.create_task("run", name, str(brief))["task_id"]

    def _new_dispatch(self, task_id: str, disp_id: str | None = None, retry_of: str | None = None,
                      *, family: str = "report") -> str:
        self._seq += 1
        did = disp_id or f"disp-{self._seq:03d}"
        if retry_of is not None:
            prior = self.store.get_dispatch(retry_of)
            if prior["status"] not in ("failed", "stopped", "circuit_broken"):
                self.store.reject_dispatch(retry_of, reason="retry fixture")
            self.store.release_workspace(prior["workspace_id"], retry_of, prior["generation"])
            return self.store.create_dispatch(task_id, dispatch_id=did, retry_of=retry_of)["dispatch_id"]
        return new_dispatch(self.store, task_id, family=family, dispatch_id=did)["dispatch_id"]

    def _settle(self, dispatch_id: str, *, verdict: str = "pass", started_at: str | None = None,
                ended_at: str | None = None, settled_at: str | None = None, notes: str = "fixture"):
        dispatch = self.store.get_dispatch(dispatch_id)
        result = finish_report(self.store, dispatch, verdict=verdict, notes=notes)
        if started_at is not None or ended_at is not None or settled_at is not None:
            self._set_dispatch_times(
                dispatch_id,
                started_at=started_at or ended_at or settled_at,
                ended_at=ended_at or settled_at or started_at,
                settled_at=settled_at or ended_at or started_at,
            )
        return result

    def _record_attr(self, dispatch_id: str, *, unit: str, family: str, role: str, dimension: str,
                     deadline_seconds: float | str | None = None, acceptance_version: str | None = None,
                     mode: str = "default"):
        dl = float(deadline_seconds) if deadline_seconds is not None else None
        return evidence_mod.record_evidence(
            self.store, dispatch_id=dispatch_id, unit_id=unit, task_family=family,
            role=role, dimension=dimension, deadline_seconds=dl,
            acceptance_version=acceptance_version, mode=mode,
        )

    def _seed_truncated_dispatch(self, dispatch_id, *, started_at: str | None = None, ended_at: str | None = None):
        dispatch = self.store.get_dispatch(dispatch_id)
        self.store.register_worker(
            dispatch_id, adapter="claude", workdir=dispatch["task_dir"], command=["fixture"],
            log_file=str(self.store.state_dir / f"{dispatch_id}.log"), status="running",
        )
        self.store.claim_worker_terminal(
            dispatch_id, "timed_out", termination_reason="timeout", exit_confirmed_at=ended_at or _iso(datetime.now(timezone.utc)),
        )
        with self.store._connect(write=True) as conn:
            conn.execute("UPDATE dispatches SET status = 'unverified' WHERE dispatch_id = ?", (dispatch_id,))
        self.store.record_failure("TRUNCATION", "missing receipt", dispatch_id=dispatch_id)
        if started_at is not None or ended_at is not None:
            self._set_dispatch_times(dispatch_id, started_at=started_at or ended_at, ended_at=ended_at or started_at)

    def _set_dispatch_times(
        self,
        dispatch_id: str,
        *,
        started_at: str,
        ended_at: str,
        settled_at: str | None = None,
        receipt_created_at: str | None = None,
    ) -> None:
        final_settled = settled_at or ended_at
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute(
                "UPDATE dispatches SET created_at = ?, started_at = ?, ended_at = ? WHERE dispatch_id = ?",
                (started_at, started_at, ended_at, dispatch_id),
            )
            conn.execute(
                "UPDATE workers SET started_at = ?, ended_at = ? WHERE dispatch_id = ?",
                (started_at, ended_at, dispatch_id),
            )
            conn.execute(
                "UPDATE outcome_settlements SET created_at = ? WHERE dispatch_id = ?",
                (final_settled, dispatch_id),
            )
            conn.execute(
                "UPDATE reviews SET created_at = ? WHERE dispatch_id = ?",
                (final_settled, dispatch_id),
            )
            if receipt_created_at is not None:
                conn.execute(
                    "UPDATE receipts SET created_at = ? WHERE dispatch_id = ?",
                    (receipt_created_at, dispatch_id),
                )
            conn.commit()


class EvidenceStatsTest(_EvidenceBase):
    def _import_two_unit_site(self):
        data = empty()
        add(data, "writer", EXECUTE, pool="cheap")
        add(data, "checker", REVIEW, pool="team")
        add(data, "judge", JUDGE, pool="senior")
        add(data, "researcher", "verifiable_research", pool="team")
        for item in data["site"]["runtime_nodes"] + data["site"]["capability_profiles"]:
            item["harness"] = "codex"
        self.cli("registry", "import", "--file", self._file(data["site"], "site.json"))
        return data

    def test_sample_inclusion_exclusion_compliance_and_resource_separation(self):
        self._import_two_unit_site()

        # 1. 2 accepted first attempts -> quality s=2, n=2
        for i in range(2):
            tid = self._new_task(f"ok{i}")
            did = self._new_dispatch(tid, f"ok-{i}", family="mechanical")
            self._settle(did, verdict="pass")
            self._record_attr(did, unit="writer", family="mechanical", role="author", dimension=EXECUTE)

        # 2. 1 failed-review QUALITY first attempt -> quality n=3, s=2
        tid_q = self._new_task("qual-fail")
        did_q = self._new_dispatch(tid_q, "qual-fail", family="mechanical")
        self._settle(did_q, verdict="fail")
        self._record_attr(did_q, unit="writer", family="mechanical", role="author", dimension=EXECUTE)

        # 3. Retry (attempt=2) on the same task that succeeds -> EXCLUDED from quality!
        did_retry = self._new_dispatch(tid_q, "qual-retry", retry_of=did_q, family="mechanical")
        self.assertEqual(self.store.get_dispatch(did_retry)["attempt"], 2)
        self._settle(did_retry, verdict="pass")
        self._record_attr(did_retry, unit="writer", family="mechanical", role="author", dimension=EXECUTE)

        # 4. CONTRACT_VIOLATION -> excluded from quality, counted in compliance_rate separately!
        tid_cv = self._new_task("tamper")
        did_cv = self._new_dispatch(tid_cv, "tamper", family="mechanical")
        self.store.record_failure("CONTRACT_VIOLATION", "protected path edit", dispatch_id=did_cv)
        self._record_attr(did_cv, unit="writer", family="mechanical", role="author", dimension=EXECUTE)

        # 5. TRUNCATION, QUOTA, INFRA -> NEVER deduct quality! Separate in resource / node_health!
        for fclass in ("TRUNCATION", "QUOTA", "INFRA"):
            tid_op = self._new_task(f"op-{fclass.lower()}")
            did_op = self._new_dispatch(tid_op, f"op-{fclass.lower()}", family="mechanical")
            self.store.record_failure(fclass, f"simulated {fclass}", dispatch_id=did_op)
            self._record_attr(did_op, unit="writer", family="mechanical", role="author", dimension=EXECUTE)

        # 6. Unsettled attempt with only a receipt claim -> EXCLUDED from quality!
        tid_unv = self._new_task("unverified")
        did_unv = self._new_dispatch(tid_unv, "unverified", family="mechanical")
        claim_receipt(self.store, did_unv, summary="worker self-report only")
        self._record_attr(did_unv, unit="writer", family="mechanical", role="author", dimension=EXECUTE)

        stats = self.cli("evidence", "stats", "--unit", "writer", "--task-family", "mechanical")
        q, = stats["quality"]
        # Quality counts ONLY: ok-0 (s), ok-1 (s), qual-fail (f) -> n=3, s=2
        self.assertEqual((q["n"], q["s"]), (3, 2))
        self.assertAlmostEqual(q["L"], beta_lower(3, 2), places=12)
        self.assertEqual(q["excluded"], {
            "retries": 1,
            "unverified": 1,
            "infra": 1,
            "quota": 1,
            "truncation": 1,
            "contract_violation": 1,
            "outside_window": 0,
        })

        # Compliance is separate: 1 violation out of evaluated dispatches (ok-0, ok-1, qual-fail, qual-retry, tamper = 5)
        comp, = stats["compliance"]
        self.assertEqual(comp["violations"], 1)
        self.assertEqual(comp["n"], 5)
        self.assertEqual(comp["s"], 4)
        self.assertAlmostEqual(comp["compliance_rate"], 4 / 5)

        # Resource signals stay at pool level (cheap pool has writer's QUOTA & TRUNCATION)
        pools = {p["pool_id"]: p for p in stats["resource"]}
        self.assertEqual(pools["cheap"]["quota_failures"], 1)
        self.assertEqual(pools["cheap"]["truncation_failures"], 1)
        self.assertEqual(pools["senior"]["quota_failures"], 0)

        # Node health stays at node level (writer node has 1 INFRA failure)
        nodes = {n["node_id"]: n for n in stats["node_health"]}
        self.assertEqual(nodes["writer"]["infra_failures"], 1)

    def test_sixty_day_window_expiry_exact_boundary(self):
        as_of = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)
        exact_edge = as_of - timedelta(days=60)
        too_old = exact_edge - timedelta(seconds=1)
        future = as_of + timedelta(seconds=1)
        recent = as_of - timedelta(days=5)

        cases = [
            ("edge", exact_edge, "pass"),       # included (s+=1, n+=1)
            ("recent", recent, "fail"),         # included (n+=1)
            ("expired", too_old, "pass"),       # excluded (outside_window)
            ("future", future, "pass"),         # excluded (outside_window)
        ]
        for name, ts, verdict in cases:
            tid = self._new_task(name)
            did = self._new_dispatch(tid, name, family="review")
            self._settle(did, verdict=verdict, settled_at=_iso(ts))
            self._record_attr(did, unit="checker", family="review", role="lead_reviewer", dimension="defect_recall")

        stats = self.cli(
            "evidence", "stats", "--unit", "checker", "--task-family", "review",
            "--window-days", "60", "--as-of", _iso(as_of),
        )
        q, = stats["quality"]
        self.assertEqual((q["n"], q["s"]), (2, 1))
        self.assertEqual(q["excluded"]["outside_window"], 1)
        self.assertEqual(q["excluded"]["unverified"], 1)

    def test_old_operational_and_cv_ledger_rows_do_not_hide_current_samples(self):
        as_of = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=5)
        old_ts = _iso(as_of - timedelta(days=61))
        for failure_class in ("INFRA", "QUOTA", "TRUNCATION", "CONTRACT_VIOLATION"):
            name = f"old_{failure_class.lower()}"
            with self.subTest(failure_class=failure_class):
                tid = self._new_task(name)
                did = self._new_dispatch(tid, name, family=name)
                self.store.record_failure(
                    failure_class, f"synthetic {failure_class} ledger entry", dispatch_id=did
                )
                with closing(sqlite3.connect(self.store.db_path)) as conn:
                    conn.execute(
                        "UPDATE failure_ledger SET created_at = ? WHERE dispatch_id = ?",
                        (old_ts, did),
                    )
                    conn.commit()
                self._settle(did, verdict="pass", settled_at=_iso(as_of - timedelta(hours=1)))
                self._record_attr(did, unit="writer", family=name, role="author", dimension=EXECUTE)
                q, = self.cli(
                    "evidence", "stats", "--task-family", name, "--as-of", _iso(as_of)
                )["quality"]
                self.assertEqual((q["n"], q["s"]), (1, 1))
                self.assertEqual(q["excluded"]["outside_window"], 0)

    def test_in_window_operational_and_cv_ledger_rows_still_exclude_quality(self):
        as_of = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=5)
        recent_ts = _iso(as_of - timedelta(days=1))
        expected_exclusion = {
            "INFRA": "infra",
            "QUOTA": "quota",
            "TRUNCATION": "truncation",
            "CONTRACT_VIOLATION": "contract_violation",
        }
        for failure_class, excluded_key in expected_exclusion.items():
            name = f"recent_{failure_class.lower()}"
            with self.subTest(failure_class=failure_class):
                tid = self._new_task(name)
                did = self._new_dispatch(tid, name, family=name)
                self.store.record_failure(
                    failure_class, f"synthetic {failure_class} ledger entry", dispatch_id=did
                )
                with closing(sqlite3.connect(self.store.db_path)) as conn:
                    conn.execute(
                        "UPDATE failure_ledger SET created_at = ? WHERE dispatch_id = ?",
                        (recent_ts, did),
                    )
                    conn.commit()
                self._settle(did, verdict="pass", settled_at=_iso(as_of - timedelta(hours=1)))
                self._record_attr(did, unit="writer", family=name, role="author", dimension=EXECUTE)
                q, = self.cli(
                    "evidence", "stats", "--task-family", name, "--as-of", _iso(as_of)
                )["quality"]
                self.assertEqual((q["n"], q["s"]), (0, 0))
                self.assertEqual(q["excluded"][excluded_key], 1)

    def test_manual_quality_window_with_accepted_settlement(self):
        as_of = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(minutes=5)
        for name, ledger_age, expected_n, expected_s in (
            ("old_quality_contract", timedelta(days=61), 1, 1),
            ("recent_quality_contract", timedelta(days=1), 1, 0),
        ):
            with self.subTest(name=name):
                tid = self._new_task(name)
                did = self._new_dispatch(tid, name, family=name)
                self._settle(did, verdict="pass", settled_at=_iso(as_of - timedelta(hours=2)))
                self.store.record_failure("QUALITY", "synthetic manual quality disproof", dispatch_id=did)
                with closing(sqlite3.connect(self.store.db_path)) as conn:
                    conn.execute(
                        "UPDATE failure_ledger SET created_at = ? WHERE dispatch_id = ?",
                        (_iso(as_of - ledger_age), did),
                    )
                    conn.commit()
                self._record_attr(did, unit="writer", family=name, role="author", dimension=EXECUTE)
                q, = self.cli(
                    "evidence", "stats", "--task-family", name, "--as-of", _iso(as_of)
                )["quality"]
                self.assertEqual((q["n"], q["s"]), (expected_n, expected_s))

    def test_beta_lower_recomputation_known_values_and_roles(self):
        as_of = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)
        # Verify 4/5 -> 0.490 (ordinary fail), 9/10 -> 0.690 (high fail), 13/14 -> 0.764 (high pass)
        for family, role, dim, total, successes, expected_l, ord_ok, high_ok in (
            ("f45", "author", BUILD, 5, 4, 0.490, False, False),
            ("f910", "adjudicator", JUDGE, 10, 9, 0.690, True, False),
            ("f1314", "research", "verifiable_research", 14, 13, 0.764, True, True),
        ):
            for i in range(total):
                tid = self._new_task(f"{family}-{i}")
                did = self._new_dispatch(tid, f"{family}-{i}", family=family)
                verdict = "pass" if i < successes else "fail"
                self._settle(did, verdict=verdict, settled_at=_iso(as_of - timedelta(hours=i + 1)))
                self._record_attr(did, unit="u1", family=family, role=role, dimension=dim)
            q, = self.cli("evidence", "stats", "--task-family", family, "--as-of", _iso(as_of))["quality"]
            self.assertEqual((q["n"], q["s"]), (total, successes))
            self.assertAlmostEqual(q["L"], expected_l, delta=0.0005)
            self.assertEqual(q["L"], beta_lower(total, successes))
            self.assertEqual(q["gates"]["ordinary"]["passed"], ord_ok)
            self.assertEqual(q["gates"]["high"]["passed"], high_ok)

    def test_delivery_on_time_rate_p90_dedup_and_grouping(self):
        self._import_two_unit_site()
        base = datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)

        # 10 on-time dispatches with durations 10..100s under deadline=120s
        for i in range(1, 11):
            tid = self._new_task(f"d-{i}")
            did = self._new_dispatch(tid, f"d-{i}", family="rev")
            start = base + timedelta(minutes=i * 3)
            end = start + timedelta(seconds=i * 10)
            self._settle(did, verdict="pass", started_at=_iso(start), ended_at=_iso(end), settled_at=_iso(end))
            self._record_attr(did, unit="checker", family="rev", role="lead_reviewer",
                              dimension="defect_recall", deadline_seconds=120)
            # Second dimension on SAME dispatch must NOT double-count delivery!
            self._record_attr(did, unit="checker", family="rev", role="lead_reviewer",
                              dimension="clean_pass", deadline_seconds=120)

        # 1 late dispatch (150s > 120s deadline) -> delivery fails (late_count=1)
        tid_late = self._new_task("d-late")
        did_late = self._new_dispatch(tid_late, "d-late", family="rev")
        s_late = base + timedelta(minutes=40)
        e_late = s_late + timedelta(seconds=150)
        self._settle(did_late, verdict="pass", started_at=_iso(s_late), ended_at=_iso(e_late), settled_at=_iso(e_late))
        self._record_attr(did_late, unit="checker", family="rev", role="lead_reviewer",
                          dimension="defect_recall", deadline_seconds=120)

        # 1 missing-receipt TRUNCATION dispatch -> delivery fails (truncated_count=1, missing_receipt_count=1)
        tid_tr = self._new_task("d-trunc")
        did_tr = self._new_dispatch(tid_tr, "d-trunc", family="rev")
        s_tr = base + timedelta(minutes=50)
        self._seed_truncated_dispatch(did_tr, started_at=_iso(s_tr), ended_at=_iso(s_tr + timedelta(seconds=60)))
        self._record_attr(did_tr, unit="checker", family="rev", role="lead_reviewer",
                          dimension="defect_recall", deadline_seconds=120)

        stats = self.cli(
            "evidence", "stats", "--unit", "checker", "--task-family", "rev",
            "--as-of", _iso(base + timedelta(hours=2)),
        )
        deliv, = stats["delivery"]
        self.assertEqual(deliv["harness"], "codex")
        self.assertEqual(deliv["model"], "checker")
        self.assertEqual(deliv["deadline_seconds"], 120.0)
        self.assertEqual((deliv["n"], deliv["s"]), (12, 10))
        self.assertAlmostEqual(deliv["L"], beta_lower(12, 10), places=12)
        self.assertEqual(deliv["diagnostics"]["late_count"], 1)
        self.assertEqual(deliv["diagnostics"]["truncated_count"], 1)
        self.assertEqual(deliv["diagnostics"]["missing_receipt_count"], 1)
        # 11 completed receipt durations: [10,20,30,40,50,60,70,80,90,100,150] -> ceil(0.9*11)-1 = 9 -> 100.0
        self.assertEqual(deliv["p90_seconds"], 100.0)

    def test_idempotency_and_worker_guard(self):
        tid = self._new_task("guard")
        did = new_dispatch(self.store, tid, family="fam")["dispatch_id"]
        with mock.patch.dict(os.environ, {"MAO_DISPATCH_ID": did}):
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "u",
                "--task-family", "fam", "--role", "research", "--dimension", "verifiable_research",
                code=7,
            )
        rec = self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "u",
            "--task-family", "fam", "--role", "research", "--dimension", "verifiable_research",
        )
        self.assertFalse(rec["replayed"])
        replay = self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "u",
            "--task-family", "fam", "--role", "research", "--dimension", "verifiable_research",
        )
        self.assertTrue(replay["replayed"])
        self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "other",
            "--task-family", "fam", "--role", "research", "--dimension", "verifiable_research",
            code=5,
        )
        self.cli(
            "evidence", "verdict", "--dispatch", did, "--dimension", "verifiable_research",
            "--verdict", "verified", code=2,
        )
        listed = self.cli("evidence", "list", "--dispatch", did)["attributions"]
        self.assertEqual(len(listed), 1)

    def test_cross_dimension_attribution_conflicts_and_replay(self):
        self._import_two_unit_site()
        field_args = {
            "unit_id": ("--unit", "writer", "other"),
            "effort": ("--effort", "default", "high"),
            "task_family": ("--task-family", "mechanical", "other_family"),
            "role": ("--role", "author", "lead_reviewer"),
            "mode": ("--mode", "default", "patch"),
            "deadline_seconds": ("--deadline-seconds", "120", "300"),
        }
        for field, (flag, original, changed) in field_args.items():
            name = f"attr_{field}"
            with self.subTest(field=field):
                tid = self._new_task(name)
                did = new_dispatch(self.store, tid, family="mechanical")["dispatch_id"]
                common = {
                    "--unit": "writer",
                    "--effort": "default",
                    "--task-family": "mechanical",
                    "--role": "author",
                    "--mode": "default",
                    "--deadline-seconds": "120",
                }
                common[flag] = original
                record_args = ["evidence", "record", "--dispatch", did]
                for key, value in common.items():
                    record_args.extend([key, value])
                record_args.extend(["--dimension", EXECUTE])
                self.cli(*record_args)

                conflicting_args = ["evidence", "record", "--dispatch", did]
                for key, value in common.items():
                    conflicting_args.extend([key, changed if key == flag else value])
                conflicting_args.extend(["--dimension", "clean_pass"])
                err = self.cli(*conflicting_args, code=2 if field == "task_family" else 5)
                if field == "task_family":
                    self.assertIn("frozen TaskSpec family", err["message"])
                    continue
                self.assertEqual(err["code"], "conflict")
                self.assertEqual(err["details"]["reason"], "cross_dimension_attribution_mismatch")
                self.assertEqual(err["details"]["conflicting_fields"], [field])
                self.assertEqual(err["details"]["existing_dimension"], EXECUTE)
                listed = self.cli("evidence", "list", "--dispatch", did)["attributions"]
                self.assertEqual([row["dimension"] for row in listed], [EXECUTE])

        tid = self._new_task("attr_allowed")
        did = new_dispatch(self.store, tid, family="mechanical")["dispatch_id"]
        shared_args = [
            "evidence", "record", "--dispatch", did, "--unit", "writer",
            "--effort", "default", "--task-family", "mechanical", "--role", "author",
            "--mode", "default", "--deadline-seconds", "120",
        ]
        first = self.cli(*shared_args, "--dimension", EXECUTE)
        second = self.cli(*shared_args, "--dimension", "clean_pass", "--notes", "independent dimension")
        self.assertFalse(second["replayed"])
        self.assertEqual(second["dimension"], "clean_pass")
        replay = self.cli(*shared_args, "--dimension", EXECUTE)
        self.assertTrue(replay["replayed"])
        self.assertEqual(replay["attribution_id"], first["attribution_id"])

    def test_evidence_notes_secret_hardening_and_benign_security_prose(self):
        tid = self._new_task("secret_notes")
        did = new_dispatch(self.store, tid, family="security_notes")["dispatch_id"]
        rejected_notes = [
            "api_key = synthetic-example-value",
            "used Bearer synthetic-example-token for the synthetic check",
            "-----BEGIN PRIVATE KEY-----",
        ]
        for notes in rejected_notes:
            with self.subTest(notes=notes):
                err = self.cli(
                    "evidence", "record", "--dispatch", did, "--unit", "writer",
                    "--task-family", "security_notes", "--role", "author", "--dimension", EXECUTE,
                    "--notes", notes, code=2,
                )
                self.assertEqual(err["code"], "validation_error")
                self.assertNotIn("synthetic-example-value", err["message"])
        self.assertEqual(self.cli("evidence", "list", "--dispatch", did)["attributions"], [])

        clean_notes = "Reviewed token handling and authorization scope; no credential material."
        rec = self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "writer",
            "--task-family", "security_notes", "--role", "author", "--dimension", EXECUTE,
            "--notes", clean_notes,
        )
        self.assertEqual(rec["notes"], clean_notes)

        bad_verdict_notes = "password: synthetic-example-password"
        self.cli(
            "evidence", "verdict", "--dispatch", did, "--dimension", EXECUTE,
            "--verdict", "verified", "--notes", bad_verdict_notes, code=2,
        )
        listed = self.cli("evidence", "list", "--dispatch", did)["attributions"]
        self.assertIsNone(listed[0]["verdict"])

    def test_bearer_prose_allowlist_and_credential_detection(self):
        benign_words = (
            "auth", "authentication", "header", "scheme", "flow", "prefix",
            "credentials", "redacted", "none", "placeholder", "token", "tokens",
        )
        for word in benign_words:
            with self.subTest(word=word):
                routing_data._reject_secret_text(
                    f"Reviewed Bearer {word} handling in the security flow", "notes"
                )

        rejected_notes = (
            "Bearer opaque-example-credential",
            "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzeW50aGV0aWMifQ.c2lnbmF0dXJl",
            "Bearer synthetic-example-token",
        )
        for notes in rejected_notes:
            with self.subTest(notes=notes):
                with self.assertRaises(ValidationError):
                    routing_data._reject_secret_text(notes, "notes")

    def test_assignment_allowlist_requires_complete_standalone_value(self):
        allowed_values = (
            "none", "null", "redacted", "removed", "placeholder", "allowed",
            "denied", "granted", "required", "optional", "verified", "valid",
            "invalid", "ok", "okay",
        )
        for value in allowed_values:
            with self.subTest(value=value):
                routing_data._reject_secret_text(f"token={value}", "notes")

        rejected_notes = (
            "token=ok-synthetic",
            "api_key=valid.synthetic",
            "password=none-synthetic",
            "Bearer token-synthetic",
        )
        for notes in rejected_notes:
            with self.subTest(notes=notes):
                with self.assertRaises(ValidationError):
                    routing_data._reject_secret_text(notes, "notes")

    def test_current_settlement_feeds_both_review_dimensions(self):
        self._import_two_unit_site()
        tid = self._new_task("rev-multi")
        dispatch = new_dispatch(self.store, tid, family="mechanical")
        did = dispatch["dispatch_id"]
        for dimension in ("defect_recall", "clean_pass"):
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "checker", "--task-family", "mechanical",
                "--role", "lead_reviewer", "--dimension", dimension,
            )
        finish_report(self.store, dispatch)
        stats = self.cli("evidence", "stats", "--unit", "checker", "--task-family", "mechanical")
        by_dim = {q["dimension"]: (q["n"], q["s"]) for q in stats["quality"]}
        self.assertEqual(by_dim, {"defect_recall": (1, 1), "clean_pass": (1, 1)})
        delivery, = stats["delivery"]
        self.assertEqual((delivery["n"], delivery["s"]), (1, 1))


class EvidenceExportE2ETest(_EvidenceBase):
    def test_export_feeds_registry_snapshot_and_plan_end_to_end(self):
        data = empty()
        add(data, "writer", EXECUTE, pool="cheap")
        add(data, "checker", REVIEW, pool="team")
        for item in data["site"]["runtime_nodes"] + data["site"]["capability_profiles"]:
            item["harness"] = "codex"
        self.cli("registry", "import", "--file", self._file(data["site"], "site.json"))

        as_of = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)
        # 6 verified first-attempt author dispatches + 1 TRUNCATION noise (must not deduct quality; 6/7 delivery passes!)
        for i in range(6):
            tid = self._new_task(f"w-{i}")
            did = self._new_dispatch(tid, f"w-{i}", family="mechanical")
            start = as_of - timedelta(hours=i + 2)
            end = start + timedelta(seconds=30 + i * 5)
            self._settle(did, verdict="pass", started_at=_iso(start), ended_at=_iso(end), settled_at=_iso(end))
            self._record_attr(did, unit="writer", family="mechanical", role="author",
                              dimension=EXECUTE, deadline_seconds=120)
        tid_noise = self._new_task("w-trunc")
        did_noise = self._new_dispatch(tid_noise, "w-trunc", family="mechanical")
        noise_ts = _iso(as_of - timedelta(minutes=55))
        self._seed_truncated_dispatch(did_noise, started_at=_iso(as_of - timedelta(hours=1)), ended_at=noise_ts)
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute("UPDATE failure_ledger SET created_at = ? WHERE dispatch_id = ?", (noise_ts, did_noise))
            conn.commit()
        self._record_attr(did_noise, unit="writer", family="mechanical", role="author",
                          dimension=EXECUTE, deadline_seconds=120)

        # 6 verified lead_reviewer dispatches covering BOTH defect_recall and clean_pass
        for i in range(6):
            tid = self._new_task(f"c-{i}")
            did = self._new_dispatch(tid, f"c-{i}", family="mechanical")
            start = as_of - timedelta(hours=i + 2)
            end = start + timedelta(seconds=20 + i * 2)
            self._settle(did, verdict="pass", started_at=_iso(start), ended_at=_iso(end), settled_at=_iso(end))
            for dim in ("defect_recall", "clean_pass"):
                self._record_attr(did, unit="checker", family="mechanical", role="lead_reviewer",
                                  dimension=dim, deadline_seconds=120)

        # Path A: export with --measurements -> registry snapshot --inputs -> mao plan
        meas_path = self._file({"measurements": data["measurements"]}, "meas.json")
        l0 = {"agents": {"codex": {"binary_found": True, "version": "1.2.3", "headless_supported": True}}}
        l0_path = self._file(l0, "l0.json")
        exported_combined = self.cli(
            "evidence", "export", "--task-family", "mechanical",
            "--as-of", _iso(as_of), "--measurements", meas_path,
        )
        self.assertEqual(exported_combined["evidence"]["writer"]["default"]["stats"][EXECUTE], {"n": 6, "s": 6})
        self.assertEqual(exported_combined["evidence"]["writer"]["default"]["stats"]["delivery"], {"n": 7, "s": 6})
        self.assertEqual(exported_combined["evidence"]["checker"]["default"]["stats"]["defect_recall"], {"n": 6, "s": 6})
        self.assertEqual(exported_combined["evidence"]["checker"]["default"]["stats"]["clean_pass"], {"n": 6, "s": 6})

        inputs_path = self._file(exported_combined, "inputs.json")
        snap = self.cli(
            "registry", "snapshot", "--wave-id", "w1",
            "--preflight", f"local={l0_path}", "--inputs", inputs_path,
        )
        req = {
            "task_family": "mechanical",
            "risk": "normal",
            "sensitivity": "internal",
            "deadline_seconds": 300,
            "require_delivery": True,
            "paths": ["direct-write"],
            "roles": {
                "author": {"dims": {EXECUTE: 0.55}},
                "lead_reviewer": {"dims": {REVIEW: 0.55}},
            },
        }
        planned = plan(req, "routing-v1", snap)
        self.assertEqual(planned["status"], "planned")
        self.assertEqual(planned["PICK"]["roles"]["author"]["unit_id"], "writer")
        self.assertEqual(planned["PICK"]["roles"]["lead_reviewer"]["unit_id"], "checker")

        # Path B: export evidence-only -> registry snapshot --inputs meas.json --evidence ev.json -> plan
        ev_only = self.cli("evidence", "export", "--task-family", "mechanical", "--as-of", _iso(as_of))
        self.assertEqual(set(ev_only.keys()), {"evidence"})
        ev_path = self._file(ev_only, "ev.json")
        snap_b = self.cli(
            "registry", "snapshot", "--wave-id", "w1",
            "--preflight", f"local={l0_path}", "--inputs", meas_path, "--evidence", ev_path,
        )
        self.assertEqual(snap_b["evidence"], snap["evidence"])
        self.assertEqual(plan(req, "routing-v1", snap_b)["status"], "planned")

        # Reject duplicate evidence in both --inputs and --evidence
        self.cli(
            "registry", "snapshot", "--wave-id", "w1",
            "--preflight", f"local={l0_path}", "--inputs", inputs_path, "--evidence", ev_path,
            code=2,
        )

        # Stratum collision guard: adding a second acceptance_version refuses silent merge
        tid_v2 = self._new_task("w-v2")
        did_v2 = self._new_dispatch(tid_v2, "w-v2", family="mechanical")
        self._settle(did_v2, verdict="pass", started_at=_iso(as_of - timedelta(minutes=10)),
                     ended_at=_iso(as_of - timedelta(minutes=9)), settled_at=_iso(as_of - timedelta(minutes=9)))
        self._record_attr(did_v2, unit="writer", family="mechanical", role="author",
                          dimension=EXECUTE, acceptance_version="v2")
        self.cli("evidence", "export", "--task-family", "mechanical", "--as-of", _iso(as_of), code=5)
        filtered = self.cli(
            "evidence", "export", "--task-family", "mechanical",
            "--acceptance-version", "v2", "--as-of", _iso(as_of),
        )
        self.assertEqual(filtered["evidence"]["writer"]["default"]["stats"][EXECUTE], {"n": 1, "s": 1})

    def test_export_refuses_ambiguous_delivery_regimes_and_filters_cleanly(self):
        data = empty()
        add(data, "writer", EXECUTE, pool="cheap")
        for item in data["site"]["runtime_nodes"] + data["site"]["capability_profiles"]:
            item["harness"] = "codex"
        self.cli("registry", "import", "--file", self._file(data["site"], "site.json"))

        as_of = datetime(2026, 12, 15, 12, 0, 0, tzinfo=timezone.utc)

        # Regime 1: 5 late dispatches under a 60s deadline (durations 70..110s -> 0/5 on-time, P90=110.0s)
        for i in range(5):
            tid = self._new_task(f"late60-{i}")
            did = self._new_dispatch(tid, f"late60-{i}", family="mechanical")
            start = as_of - timedelta(hours=10 - i)
            end = start + timedelta(seconds=70 + i * 10)
            self._settle(did, verdict="pass", started_at=_iso(start), ended_at=_iso(end), settled_at=_iso(end))
            self._record_attr(did, unit="writer", family="mechanical", role="author",
                              dimension=EXECUTE, deadline_seconds=60)

        # Regime 2: 5 on-time dispatches under a 3600s deadline (durations 30..50s -> 5/5 on-time, P90=50.0s)
        for i in range(5):
            tid = self._new_task(f"ok3600-{i}")
            did = self._new_dispatch(tid, f"ok3600-{i}", family="mechanical")
            start = as_of - timedelta(hours=5 - i)
            end = start + timedelta(seconds=30 + i * 5)
            self._settle(did, verdict="pass", started_at=_iso(start), ended_at=_iso(end), settled_at=_iso(end))
            self._record_attr(did, unit="writer", family="mechanical", role="author",
                              dimension=EXECUTE, deadline_seconds=3600)

        # `evidence stats` preserves both deadline regimes separately
        stats = self.cli("evidence", "stats", "--task-family", "mechanical", "--as-of", _iso(as_of))
        deliv_by_dl = {d["deadline_seconds"]: d for d in stats["delivery"]}
        self.assertEqual(set(deliv_by_dl.keys()), {60.0, 3600.0})
        self.assertEqual((deliv_by_dl[60.0]["n"], deliv_by_dl[60.0]["s"]), (5, 0))
        self.assertEqual(deliv_by_dl[60.0]["diagnostics"]["late_count"], 5)
        self.assertEqual(deliv_by_dl[60.0]["p90_seconds"], 110.0)
        self.assertEqual((deliv_by_dl[3600.0]["n"], deliv_by_dl[3600.0]["s"]), (5, 5))
        self.assertEqual(deliv_by_dl[3600.0]["diagnostics"]["late_count"], 0)
        self.assertEqual(deliv_by_dl[3600.0]["p90_seconds"], 50.0)

        # `evidence export` without --deadline-seconds MUST refuse to silently merge regimes
        err = self.cli("evidence", "export", "--task-family", "mechanical", "--as-of", _iso(as_of), code=5)
        self.assertEqual(err["code"], "conflict")
        self.assertEqual(err["details"]["deadline_seconds"], [60.0, 3600.0])
        self.assertIn("--deadline-seconds", err["message"])

        # Explicit --deadline-seconds selects each single regime cleanly
        exp_60 = self.cli(
            "evidence", "export", "--task-family", "mechanical",
            "--deadline-seconds", "60", "--as-of", _iso(as_of),
        )
        self.assertEqual(exp_60["evidence"]["writer"]["default"]["stats"]["delivery"], {"n": 5, "s": 0})
        self.assertEqual(exp_60["evidence"]["writer"]["default"]["p90_seconds"], 110.0)

        exp_3600 = self.cli(
            "evidence", "export", "--task-family", "mechanical",
            "--deadline-seconds", "3600", "--as-of", _iso(as_of),
        )
        self.assertEqual(exp_3600["evidence"]["writer"]["default"]["stats"]["delivery"], {"n": 5, "s": 5})
        self.assertEqual(exp_3600["evidence"]["writer"]["default"]["p90_seconds"], 50.0)

        # Mixing an unbounded (None) deadline with numeric deadlines also refuses cleanly (no sort TypeError)
        tid_none = self._new_task("no-dl")
        did_none = self._new_dispatch(tid_none, "no-dl", family="mechanical")
        start_n = as_of - timedelta(minutes=30)
        end_n = start_n + timedelta(seconds=20)
        self._settle(did_none, verdict="pass", started_at=_iso(start_n), ended_at=_iso(end_n), settled_at=_iso(end_n))
        self._record_attr(did_none, unit="writer", family="mechanical", role="author", dimension=EXECUTE)
        err_none = self.cli("evidence", "export", "--task-family", "mechanical", "--as-of", _iso(as_of), code=5)
        self.assertEqual(err_none["details"]["deadline_seconds"], [60.0, 1800.0, 3600.0])

        # Mixing distinct modes under the same deadline refuses until --mode is specified
        tid_mode = self._new_task("patch-mode")
        did_mode = self._new_dispatch(tid_mode, "patch-mode", family="mechanical")
        start_m = as_of - timedelta(minutes=20)
        end_m = start_m + timedelta(seconds=25)
        self._settle(did_mode, verdict="pass", started_at=_iso(start_m), ended_at=_iso(end_m), settled_at=_iso(end_m))
        self._record_attr(did_mode, unit="writer", family="mechanical", role="author",
                          dimension=EXECUTE, mode="patch", deadline_seconds=3600)
        err_mode = self.cli(
            "evidence", "export", "--task-family", "mechanical",
            "--deadline-seconds", "3600", "--as-of", _iso(as_of),
            code=5,
        )
        self.assertEqual(err_mode["details"]["modes"], ["default", "patch"])
        self.assertIn("--mode", err_mode["message"])
        exp_mode = self.cli(
            "evidence", "export", "--task-family", "mechanical",
            "--deadline-seconds", "3600", "--mode", "default", "--as-of", _iso(as_of),
        )
        self.assertEqual(exp_mode["evidence"]["writer"]["default"]["stats"]["delivery"], {"n": 5, "s": 5})

        # Guard also refuses distinct harness or model availability bindings if they vary for a unit
        fake_raw = {
            "quality": [],
            "_quality_strata": {},
            "_deliv_raw_by_unit_effort": {
                ("writer", "default"): [
                    {"harness": "codex", "model": "m1", "mode": "default", "deadline_seconds": 3600.0, "succeeded": True, "duration": 30.0},
                    {"harness": "claude", "model": "m2", "mode": "default", "deadline_seconds": 3600.0, "succeeded": True, "duration": 40.0},
                ],
            },
        }
        with mock.patch("mao.evidence._aggregate_internal", return_value=fake_raw):
            with self.assertRaises(ConflictError) as ctx:
                evidence_mod.export_evidence(self.store, task_family="mechanical")
        self.assertEqual(ctx.exception.details["harnesses"], ["claude", "codex"])
        self.assertEqual(ctx.exception.details["models"], ["m1", "m2"])


class ShadowComparisonTest(_EvidenceBase):
    def _sample_plans(self, *, task_spec=None):
        data = empty()
        add(data, "a", BUILD)
        add(data, "b", REVIEW)
        req = requirement()
        if task_spec is not None:
            req = {**req, "task_spec": task_spec}
        planned = plan(req, "routing-v1", data)
        self.assertEqual(planned["status"], "planned")
        data_frozen = empty()
        add(data_frozen, "a", BUILD)
        frozen = plan(req, "routing-v1", data_frozen)
        self.assertEqual(frozen["status"], "frozen")
        return planned, frozen

    def test_record_outcome_report_and_zero_dispatch_side_effects(self):
        tid = self._new_task("shadow-task")
        did = self._new_dispatch(tid, "shadow-disp", family="build")
        self._settle(did, verdict="pass")
        planned, frozen = self._sample_plans()
        planned_dispatch, _ = self._sample_plans(task_spec=self.store.get_task_spec(tid)["spec"])
        planned_file = self._file(planned, "planned.json")
        planned_dispatch_file = self._file(planned_dispatch, "planned-dispatch.json")
        frozen_file = self._file(frozen, "frozen.json")

        before_dispatches = self.store.list_dispatches()
        before_workers = self.store.list_workers()
        before_pools = self.store.list_pools()
        before_plan_text = Path(planned_file).read_text(encoding="utf-8")
        before_planned_dispatch_text = Path(planned_dispatch_file).read_text(encoding="utf-8")

        # 1. Exact hit on planned
        hit = self.cli(
            "shadow", "record", "--id", "cmp-hit", "--plan-file", planned_dispatch_file,
            "--actual-path", "direct-write",
            "--actual-role", "author=a", "--actual-role", "lead_reviewer=b",
            "--task", tid, "--dispatch", did, "--task-family", "build", "--risk", "normal",
            "--outcome", "verified", "--outcome-notes", "clean pass",
        )
        self.assertTrue(hit["exact_match"])
        self.assertTrue(hit["unit_match"])
        self.assertEqual(hit["disagreement_reasons"], [])

        # 2. Effort-only disagreement (unit_match=True, exact_match=False) via --actual-file
        act_effort = self._file(
            {"path": "direct-write", "roles": {"author": {"unit_id": "a", "effort": "high"}, "lead_reviewer": {"unit_id": "b", "effort": "default"}}},
            "act-effort.json",
        )
        eff_diff = self.cli(
            "shadow", "record", "--id", "cmp-eff", "--plan-file", planned_file,
            "--actual-file", act_effort, "--task-family", "build", "--override-reason", "extra depth",
        )
        self.assertFalse(eff_diff["exact_match"])
        self.assertTrue(eff_diff["unit_match"])
        self.assertEqual(eff_diff["disagreement_reasons"], ["effort_mismatch:author"])

        # Attach outcome later + test idempotent replay & conflict guard
        updated = self.cli("shadow", "outcome", "cmp-eff", "--outcome", "refuted", "--notes", "regression")
        self.assertFalse(updated["replayed"])
        self.assertEqual(updated["outcome"], "refuted")
        self.assertTrue(
            self.cli("shadow", "outcome", "cmp-eff", "--outcome", "refuted", "--notes", "regression")["replayed"]
        )
        self.cli("shadow", "outcome", "cmp-eff", "--outcome", "verified", code=5)

        # 3. Frozen agreement (plan frozen + coordinator froze)
        f_hit = self.cli(
            "shadow", "record", "--id", "cmp-fhit", "--plan-file", frozen_file,
            "--actual-frozen", "--task-family", "build", "--outcome", "cancelled",
        )
        self.assertTrue(f_hit["exact_match"])
        self.assertTrue(f_hit["unit_match"])

        # 4. Dispatched while frozen (disagreement)
        f_diff = self.cli(
            "shadow", "record", "--id", "cmp-fdiff", "--plan-file", frozen_file,
            "--actual-path", "direct-write", "--actual-role", "author=a", "--actual-role", "lead_reviewer=b",
            "--task-family", "build", "--override-reason", "approved emergency override",
        )
        self.assertFalse(f_diff["exact_match"])
        self.assertEqual(f_diff["disagreement_reasons"], ["dispatched_while_frozen"])

        # Query show, list, report
        self.assertEqual(self.cli("shadow", "show", "cmp-hit")["comparison_id"], "cmp-hit")
        only_diffs = self.cli("shadow", "list", "--disagreements-only")["comparisons"]
        self.assertEqual({c["comparison_id"] for c in only_diffs}, {"cmp-eff", "cmp-fdiff"})

        report = self.cli("shadow", "report", "--task-family", "build")
        self.assertEqual(report["total"], 4)
        self.assertEqual(report["hits"], 2)
        self.assertEqual(report["unit_hits"], 3)
        self.assertEqual(report["disagreements_count"], 2)
        self.assertAlmostEqual(report["hit_rate"], 0.5)
        self.assertAlmostEqual(report["unit_hit_rate"], 0.75)
        self.assertEqual(report["by_plan_status"]["planned"]["hits"], 1)
        self.assertEqual(report["by_plan_status"]["frozen"]["hits"], 1)
        self.assertEqual(report["by_outcome"]["agreed"], {"cancelled": 1, "verified": 1})
        self.assertEqual(report["by_outcome"]["disagreed"], {"pending": 1, "refuted": 1})
        self.assertEqual({d["comparison_id"] for d in report["disagreements"]}, {"cmp-eff", "cmp-fdiff"})

        # Zero side effects on orchestration tables or plan.json!
        self.assertEqual(self.store.list_dispatches(), before_dispatches)
        self.assertEqual(self.store.list_workers(), before_workers)
        self.assertEqual(self.store.list_pools(), before_pools)
        self.assertEqual(Path(planned_file).read_text(encoding="utf-8"), before_plan_text)
        self.assertEqual(Path(planned_dispatch_file).read_text(encoding="utf-8"), before_planned_dispatch_text)

        # Worker env guard & secret rejection
        with mock.patch.dict(os.environ, {"MAO_LAUNCH_TOKEN": "tok"}):
            self.cli("shadow", "record", "--plan-file", frozen_file, "--actual-frozen", code=7)
        secret_plan = dict(frozen, api_key="secret-value")
        self.cli("shadow", "record", "--plan-file", self._file(secret_plan, "sec.json"), "--actual-frozen", code=2)

    def test_free_form_shadow_notes_secret_hardening(self):
        _, frozen = self._sample_plans()
        frozen_file = self._file(frozen, "frozen-secret-notes.json")
        rejected = [
            ("cmp-secret-override", ["--override-reason", "token=synthetic-example-token"]),
            ("cmp-secret-outcome", [
                "--outcome", "verified", "--outcome-notes", "-----BEGIN RSA PRIVATE KEY-----",
            ]),
        ]
        for comparison_id, extra_args in rejected:
            with self.subTest(comparison_id=comparison_id):
                self.cli(
                    "shadow", "record", "--id", comparison_id, "--plan-file", frozen_file,
                    "--actual-frozen", "--task-family", "build", *extra_args, code=2,
                )
                self.cli("shadow", "show", comparison_id, code=3)

        clean = self.cli(
            "shadow", "record", "--id", "cmp-clean-notes", "--plan-file", frozen_file,
            "--actual-frozen", "--task-family", "build",
            "--override-reason", "reviewed token handling and authorization scope",
            "--outcome", "cancelled", "--outcome-notes", "authorization and token rotation checked",
        )
        self.assertEqual(clean["override_reason"], "reviewed token handling and authorization scope")

        self.cli(
            "shadow", "record", "--id", "cmp-pending-notes", "--plan-file", frozen_file,
            "--actual-frozen", "--task-family", "build",
        )
        self.cli(
            "shadow", "outcome", "cmp-pending-notes", "--outcome", "refuted",
            "--notes", "Bearer synthetic-example-outcome-token", code=2,
        )
        pending = self.cli("shadow", "show", "cmp-pending-notes")
        self.assertIsNone(pending["outcome"])
        updated = self.cli(
            "shadow", "outcome", "cmp-pending-notes", "--outcome", "refuted",
            "--notes", "reviewed authorization evidence and token handling",
        )
        self.assertEqual(updated["outcome_notes"], "reviewed authorization evidence and token handling")
