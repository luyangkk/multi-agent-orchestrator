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

from mao import evidence as evidence_mod, registry
from mao.db import MaoStore, _SCHEMA_STATEMENTS
from mao.errors import ConflictError, MaoError
from mao.models import SCHEMA_VERSION
from mao.selector import beta_lower, plan
from tests.test_general_routing import RoutingTest
from tests.test_selector import BUILD, EXECUTE, JUDGE, REVIEW, add, empty, requirement


def _check_done():
    return {
        "argv": [
            sys.executable,
            "-c",
            "from pathlib import Path; raise SystemExit(not Path('done').exists())",
        ]
    }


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
        brief = self.root / f"{name}.md"
        brief.write_text("# brief\n", encoding="utf-8")
        return self.store.create_task("run", name, str(brief))["task_id"]

    def _new_dispatch(self, task_id: str, disp_id: str | None = None, retry_of: str | None = None) -> str:
        self._seq += 1
        did = disp_id or f"disp-{self._seq:03d}"
        return self.store.create_dispatch(task_id, dispatch_id=did, retry_of=retry_of)["dispatch_id"]

    def _set_dispatch_times(
        self,
        dispatch_id: str,
        *,
        started_at: str,
        ended_at: str,
        receipt_created_at: str | None = None,
        receipt_verified_at: str | None = None,
    ) -> None:
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute(
                "UPDATE dispatches SET created_at = ?, started_at = ?, ended_at = ? WHERE dispatch_id = ?",
                (started_at, started_at, ended_at, dispatch_id),
            )
            if receipt_created_at is not None:
                conn.execute(
                    "UPDATE receipts SET created_at = ?, verified_at = COALESCE(?, verified_at) WHERE dispatch_id = ?",
                    (receipt_created_at, receipt_verified_at, dispatch_id),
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

    def _contract_verify(self, task_id: str, dispatch_id: str, *, pass_check: bool = True, tamper: bool = False):
        work = self.root / f"work-{dispatch_id}"
        work.mkdir()
        accept = work / "accept.py"
        accept.write_text("orig", encoding="utf-8")
        spec_path = self._file(
            {"risk": "low", "protected_paths": ["accept.py"], "checks": [_check_done()]},
            f"spec-{dispatch_id}.json",
        )
        cid = f"c-{dispatch_id}"
        self.cli("contract", "create", "--id", cid, "--task", task_id, "--root", str(work), "--spec-file", spec_path)
        if tamper:
            time.sleep(0.02)
            accept.write_text("tampered", encoding="utf-8")
        elif pass_check:
            (work / "done").touch()
        self.store.record_receipt(dispatch_id, "succeeded", "completed")
        ev = self.cli("contract", "verify", cid, "--dispatch", dispatch_id)
        return cid, work, ev

    def test_sample_inclusion_exclusion_compliance_and_resource_separation(self):
        self._import_two_unit_site()

        # 1. 2 contract-verified first attempts -> quality s=2, n=2
        for i in range(2):
            tid = self._new_task(f"ok{i}")
            did = self._new_dispatch(tid, f"ok-{i}")
            _, _, ev = self._contract_verify(tid, did, pass_check=True)
            self.assertEqual(ev["verdict"], "verified")
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "writer",
                "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
            )

        # 2. 1 contract-refuted QUALITY first attempt -> quality n=3, s=2 (NOT double-counted with ledger!)
        tid_q = self._new_task("qual-fail")
        did_q = self._new_dispatch(tid_q, "qual-fail")
        _, _, ev_q = self._contract_verify(tid_q, did_q, pass_check=False)
        self.assertEqual(ev_q["verdict"], "refuted")
        self.assertEqual(self.store.list_failures(dispatch_id=did_q)[0]["failure_class"], "QUALITY")
        self.cli(
            "evidence", "record", "--dispatch", did_q, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )

        # 3. Retry (attempt=2) on the same task that succeeds -> EXCLUDED from quality!
        self.store.reopen_task(tid_q, notes="retry test")
        did_retry = self._new_dispatch(tid_q, "qual-retry")
        self.assertEqual(self.store.get_dispatch(did_retry)["attempt"], 2)
        self._contract_verify(tid_q, did_retry, pass_check=True)
        self.cli(
            "evidence", "record", "--dispatch", did_retry, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )

        # 4. CONTRACT_VIOLATION -> excluded from quality, counted in compliance_rate separately!
        tid_cv = self._new_task("tamper")
        did_cv = self._new_dispatch(tid_cv, "tamper")
        _, _, ev_cv = self._contract_verify(tid_cv, did_cv, tamper=True)
        self.assertEqual(ev_cv["verdict"], "refuted")
        self.assertEqual(self.store.list_failures(dispatch_id=did_cv)[0]["failure_class"], "CONTRACT_VIOLATION")
        self.cli(
            "evidence", "record", "--dispatch", did_cv, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )

        # 5. TRUNCATION, QUOTA, INFRA -> NEVER deduct quality! Separate in resource / node_health!
        for fclass in ("TRUNCATION", "QUOTA", "INFRA"):
            tid_op = self._new_task(f"op-{fclass.lower()}")
            did_op = self._new_dispatch(tid_op, f"op-{fclass.lower()}")
            self.store.claim_dispatch_terminal(did_op, "failed", last_failure=fclass)
            self.store.record_failure(fclass, f"simulated {fclass}", dispatch_id=did_op)
            self.cli(
                "evidence", "record", "--dispatch", did_op, "--unit", "writer",
                "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
            )

        # 6. Unverified contract (tree drift after verified) & internal-only receipt -> EXCLUDED from quality!
        tid_dr = self._new_task("drift")
        did_dr = self._new_dispatch(tid_dr, "drift")
        cid_dr, work_dr, _ = self._contract_verify(tid_dr, did_dr, pass_check=True)
        (work_dr / "extra.txt").write_text("mutated", encoding="utf-8")
        self.assertEqual(self.cli("contract", "recheck", cid_dr)["verdict"], "unverified")
        self.cli(
            "evidence", "record", "--dispatch", did_dr, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )

        tid_int = self._new_task("internal")
        did_int = self._new_dispatch(tid_int, "internal")
        self.store.record_receipt(did_int, "succeeded", "done")
        self.store.verify_receipt(did_int, status="internal-only", notes="self check only")
        self.cli(
            "evidence", "record", "--dispatch", did_int, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )

        # 7. Refuted contract that later drifts -> previous_refuted still counts as QUALITY failure!
        tid_pr = self._new_task("prev-ref")
        did_pr = self._new_dispatch(tid_pr, "prev-ref")
        cid_pr, work_pr, _ = self._contract_verify(tid_pr, did_pr, pass_check=False)
        (work_pr / "later.txt").write_text("drift", encoding="utf-8")
        drifted_ref = self.cli("contract", "recheck", cid_pr)
        self.assertEqual(drifted_ref["verdict"], "unverified")
        self.assertIn("previous_refuted", drifted_ref["reasons"])
        self.cli(
            "evidence", "record", "--dispatch", did_pr, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )

        stats = self.cli("evidence", "stats", "--unit", "writer", "--task-family", "mechanical")
        q, = stats["quality"]
        # Quality counts ONLY: ok-0 (s), ok-1 (s), qual-fail (f), prev-ref (f) -> n=4, s=2!
        self.assertEqual((q["n"], q["s"]), (4, 2))
        self.assertAlmostEqual(q["L"], beta_lower(4, 2), places=12)
        self.assertEqual(q["excluded"], {
            "retries": 1,
            "unverified": 2,  # drift + internal-only
            "infra": 1,
            "quota": 1,
            "truncation": 1,
            "contract_violation": 1,
            "outside_window": 0,
        })

        # Compliance is separate: 1 violation out of evaluated dispatches (ok-0, ok-1, qual-fail, qual-retry, tamper, drift, internal, prev-ref = 8)
        comp, = stats["compliance"]
        self.assertEqual(comp["violations"], 1)
        self.assertEqual(comp["n"], 8)
        self.assertEqual(comp["s"], 7)
        self.assertAlmostEqual(comp["compliance_rate"], 7 / 8)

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
            ("edge", exact_edge, "verified"),      # included (s+=1, n+=1)
            ("recent", recent, "refuted"),          # included (n+=1)
            ("expired", too_old, "verified"),       # excluded (outside_window)
            ("future", future, "verified"),         # excluded (outside_window)
        ]
        for name, ts, verdict in cases:
            tid = self._new_task(name)
            did = self._new_dispatch(tid, name)
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "checker",
                "--task-family", "review", "--role", "lead_reviewer", "--dimension", "defect_recall",
                "--verdict", verdict, "--verdict-source", "independent_review",
                "--verdict-at", _iso(ts),
            )

        stats = self.cli(
            "evidence", "stats", "--unit", "checker", "--task-family", "review",
            "--window-days", "60", "--as-of", _iso(as_of),
        )
        q, = stats["quality"]
        self.assertEqual((q["n"], q["s"]), (2, 1))
        self.assertEqual(q["excluded"]["outside_window"], 2)

        # Verify contract verdict expiry using --as-of without mutating sealed evidence hashes!
        tid_c = self._new_task("contract-win")
        did_c = self._new_dispatch(tid_c, "contract-win")
        _, _, ev = self._contract_verify(tid_c, did_c, pass_check=True)
        self.cli(
            "evidence", "record", "--dispatch", did_c, "--unit", "writer",
            "--task-family", "build", "--role", "author", "--dimension", BUILD,
        )
        ver_dt = datetime.fromisoformat(ev["verified_at"].replace("Z", "+00:00"))
        in_win = self.cli(
            "evidence", "stats", "--unit", "writer", "--task-family", "build",
            "--as-of", _iso(ver_dt + timedelta(days=60)),
        )["quality"][0]
        self.assertEqual((in_win["n"], in_win["s"]), (1, 1))
        out_win = self.cli(
            "evidence", "stats", "--unit", "writer", "--task-family", "build",
            "--as-of", _iso(ver_dt + timedelta(days=60, seconds=1)),
        )["quality"][0]
        self.assertEqual((out_win["n"], out_win["s"]), (0, 0))
        self.assertEqual(out_win["excluded"]["outside_window"], 1)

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
                did = self._new_dispatch(tid, f"{family}-{i}")
                verdict = "verified" if i < successes else "refuted"
                self.cli(
                    "evidence", "record", "--dispatch", did, "--unit", "u1",
                    "--task-family", family, "--role", role, "--dimension", dim,
                    "--verdict", verdict, "--verdict-at", _iso(as_of - timedelta(hours=i + 1)),
                )
            q, = self.cli("evidence", "stats", "--task-family", family, "--as-of", _iso(as_of))["quality"]
            self.assertEqual((q["n"], q["s"]), (total, successes))
            self.assertAlmostEqual(q["L"], expected_l, delta=0.0005)
            self.assertEqual(q["L"], beta_lower(total, successes))
            self.assertEqual(q["gates"]["ordinary"]["passed"], ord_ok)
            self.assertEqual(q["gates"]["high"]["passed"], high_ok)

    def test_delivery_on_time_rate_p90_dedup_and_grouping(self):
        self._import_two_unit_site()
        base = datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)

        # 10 on-time dispatches with durations 10..100s under deadline=120s -> P90 = 90.0s
        for i in range(1, 11):
            tid = self._new_task(f"d-{i}")
            did = self._new_dispatch(tid, f"d-{i}")
            self.store.record_receipt(did, "succeeded", "ok")
            start = base + timedelta(minutes=i * 3)
            end = start + timedelta(seconds=i * 10)
            self._set_dispatch_times(did, started_at=_iso(start), ended_at=_iso(end), receipt_created_at=_iso(end))
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "checker",
                "--task-family", "rev", "--role", "lead_reviewer", "--dimension", "defect_recall",
                "--deadline-seconds", "120",
            )
            # Second dimension on SAME dispatch must NOT double-count delivery!
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "checker",
                "--task-family", "rev", "--role", "lead_reviewer", "--dimension", "clean_pass",
                "--deadline-seconds", "120",
            )

        # 1 late dispatch (150s > 120s deadline) -> delivery fails (late_count=1)
        tid_late = self._new_task("d-late")
        did_late = self._new_dispatch(tid_late, "d-late")
        self.store.record_receipt(did_late, "succeeded", "late")
        s_late = base + timedelta(minutes=40)
        e_late = s_late + timedelta(seconds=150)
        self._set_dispatch_times(did_late, started_at=_iso(s_late), ended_at=_iso(e_late), receipt_created_at=_iso(e_late))
        self.cli(
            "evidence", "record", "--dispatch", did_late, "--unit", "checker",
            "--task-family", "rev", "--role", "lead_reviewer", "--dimension", "defect_recall",
            "--deadline-seconds", "120",
        )

        # 1 missing-receipt TRUNCATION dispatch -> delivery fails (truncated_count=1, missing_receipt_count=1)
        tid_tr = self._new_task("d-trunc")
        did_tr = self._new_dispatch(tid_tr, "d-trunc")
        self.store.claim_dispatch_terminal(did_tr, "unverified", last_failure="missing receipt")
        s_tr = base + timedelta(minutes=50)
        self._set_dispatch_times(did_tr, started_at=_iso(s_tr), ended_at=_iso(s_tr + timedelta(seconds=60)))
        self.cli(
            "evidence", "record", "--dispatch", did_tr, "--unit", "checker",
            "--task-family", "rev", "--role", "lead_reviewer", "--dimension", "defect_recall",
            "--deadline-seconds", "120",
        )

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

    def test_idempotency_verdict_attachment_and_worker_guard(self):
        tid = self._new_task("guard")
        did = self._new_dispatch(tid, "guard")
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
        ver = self.cli(
            "evidence", "verdict", "--dispatch", did, "--dimension", "verifiable_research",
            "--verdict", "verified", "--verdict-source", "citation_check",
        )
        self.assertFalse(ver["replayed"])
        self.assertEqual(ver["verdict"], "verified")
        self.assertTrue(
            self.cli(
                "evidence", "verdict", "--dispatch", did, "--dimension", "verifiable_research",
                "--verdict", "verified", "--verdict-source", "citation_check",
            )["replayed"]
        )
        self.cli(
            "evidence", "verdict", "--dispatch", did, "--dimension", "verifiable_research",
            "--verdict", "refuted", code=5,
        )
        listed = self.cli("evidence", "list", "--dispatch", did)["attributions"]
        self.assertEqual(len(listed), 1)

    def test_documented_multi_dimension_review_verdict_workflow(self):
        self._import_two_unit_site()
        tid = self._new_task("rev-multi")
        did = self._new_dispatch(tid, "rev-multi")
        self.store.record_receipt(did, "succeeded", "independent review completed")

        # 1. Record first review dimension with inline verdict (as documented in docs/general-routing.md)
        rec_recall = self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "checker",
            "--task-family", "mechanical", "--role", "lead_reviewer", "--dimension", "defect_recall",
            "--verdict", "verified", "--verdict-source", "independent_review",
        )
        self.assertFalse(rec_recall["replayed"])
        self.assertEqual(rec_recall["dimension"], "defect_recall")
        self.assertEqual(rec_recall["verdict"], "verified")

        # Calling `evidence verdict` for an unattributed second dimension fails closed with NotFoundError (exit 3)
        missing_err = self.cli(
            "evidence", "verdict", "--dispatch", did,
            "--dimension", "clean_pass", "--verdict", "verified",
            "--verdict-source", "independent_review",
            code=3,
        )
        self.assertEqual(missing_err["code"], "not_found")

        # 2. Explicitly record the second review dimension attribution, then attach its verdict
        rec_clean = self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "checker",
            "--task-family", "mechanical", "--role", "lead_reviewer", "--dimension", "clean_pass",
        )
        self.assertFalse(rec_clean["replayed"])
        self.assertEqual(rec_clean["dimension"], "clean_pass")
        self.assertIsNone(rec_clean["verdict"])

        ver_clean = self.cli(
            "evidence", "verdict", "--dispatch", did,
            "--dimension", "clean_pass", "--verdict", "verified",
            "--verdict-source", "independent_review",
        )
        self.assertFalse(ver_clean["replayed"])
        self.assertEqual(ver_clean["dimension"], "clean_pass")
        self.assertEqual(ver_clean["verdict"], "verified")
        self.assertEqual(ver_clean["verdict_source"], "independent_review")

        listed = self.cli("evidence", "list", "--dispatch", did)["attributions"]
        self.assertEqual({r["dimension"]: r["verdict"] for r in listed}, {
            "defect_recall": "verified",
            "clean_pass": "verified",
        })

        stats = self.cli("evidence", "stats", "--unit", "checker", "--task-family", "mechanical")
        by_dim = {q["dimension"]: (q["n"], q["s"]) for q in stats["quality"]}
        self.assertEqual(by_dim, {"defect_recall": (1, 1), "clean_pass": (1, 1)})
        deliv, = stats["delivery"]
        self.assertEqual((deliv["n"], deliv["s"]), (1, 1))

    def test_tampered_contract_evidence_fails_closed_in_stats(self):
        tid = self._new_task("tamper-db")
        did = self._new_dispatch(tid, "tamper-db")
        self._contract_verify(tid, did, pass_check=True)
        self.cli(
            "evidence", "record", "--dispatch", did, "--unit", "writer",
            "--task-family", "build", "--role", "author", "--dimension", BUILD,
        )
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute("UPDATE contract_evidence SET evidence_json = '{}'")
            conn.commit()
        self.cli("evidence", "stats", "--unit", "writer", code=7)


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
            did = self._new_dispatch(tid, f"w-{i}")
            start = as_of - timedelta(hours=i + 2)
            end = start + timedelta(seconds=30 + i * 5)
            self.store.record_receipt(did, "succeeded", "done")
            self.store.verify_receipt(did, status="verified", notes="checked")
            self._set_dispatch_times(
                did, started_at=_iso(start), ended_at=_iso(end),
                receipt_created_at=_iso(end), receipt_verified_at=_iso(end),
            )
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "writer",
                "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
                "--deadline-seconds", "120",
            )
        tid_noise = self._new_task("w-trunc")
        did_noise = self._new_dispatch(tid_noise, "w-trunc")
        self.store.claim_dispatch_terminal(did_noise, "unverified", last_failure="missing receipt")
        noise_ts = _iso(as_of - timedelta(minutes=55))
        self._set_dispatch_times(
            did_noise, started_at=_iso(as_of - timedelta(hours=1)), ended_at=noise_ts,
        )
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute("UPDATE failure_ledger SET created_at = ? WHERE dispatch_id = ?", (noise_ts, did_noise))
            conn.commit()
        self.cli(
            "evidence", "record", "--dispatch", did_noise, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
            "--deadline-seconds", "120",
        )

        # 6 verified lead_reviewer dispatches covering BOTH defect_recall and clean_pass
        for i in range(6):
            tid = self._new_task(f"c-{i}")
            did = self._new_dispatch(tid, f"c-{i}")
            start = as_of - timedelta(hours=i + 2)
            end = start + timedelta(seconds=20 + i * 2)
            self.store.record_receipt(did, "succeeded", "reviewed")
            self._set_dispatch_times(did, started_at=_iso(start), ended_at=_iso(end), receipt_created_at=_iso(end))
            for dim in ("defect_recall", "clean_pass"):
                self.cli(
                    "evidence", "record", "--dispatch", did, "--unit", "checker",
                    "--task-family", "mechanical", "--role", "lead_reviewer", "--dimension", dim,
                    "--deadline-seconds", "120", "--verdict", "verified",
                    "--verdict-source", "independent_review", "--verdict-at", _iso(end),
                )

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
        did_v2 = self._new_dispatch(tid_v2, "w-v2")
        self.store.record_receipt(did_v2, "succeeded", "done")
        self.store.verify_receipt(did_v2, status="verified")
        self._set_dispatch_times(
            did_v2, started_at=_iso(as_of - timedelta(minutes=10)), ended_at=_iso(as_of - timedelta(minutes=9)),
            receipt_created_at=_iso(as_of - timedelta(minutes=9)), receipt_verified_at=_iso(as_of - timedelta(minutes=9)),
        )
        self.cli(
            "evidence", "record", "--dispatch", did_v2, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
            "--acceptance-version", "v2",
        )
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
            did = self._new_dispatch(tid, f"late60-{i}")
            start = as_of - timedelta(hours=10 - i)
            end = start + timedelta(seconds=70 + i * 10)
            self.store.record_receipt(did, "succeeded", "completed late")
            self.store.verify_receipt(did, status="verified", notes="checked")
            self._set_dispatch_times(
                did, started_at=_iso(start), ended_at=_iso(end),
                receipt_created_at=_iso(end), receipt_verified_at=_iso(end),
            )
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "writer",
                "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
                "--deadline-seconds", "60",
            )

        # Regime 2: 5 on-time dispatches under a 3600s deadline (durations 30..50s -> 5/5 on-time, P90=50.0s)
        for i in range(5):
            tid = self._new_task(f"ok3600-{i}")
            did = self._new_dispatch(tid, f"ok3600-{i}")
            start = as_of - timedelta(hours=5 - i)
            end = start + timedelta(seconds=30 + i * 5)
            self.store.record_receipt(did, "succeeded", "completed on time")
            self.store.verify_receipt(did, status="verified", notes="checked")
            self._set_dispatch_times(
                did, started_at=_iso(start), ended_at=_iso(end),
                receipt_created_at=_iso(end), receipt_verified_at=_iso(end),
            )
            self.cli(
                "evidence", "record", "--dispatch", did, "--unit", "writer",
                "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
                "--deadline-seconds", "3600",
            )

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
        did_none = self._new_dispatch(tid_none, "no-dl")
        start_n = as_of - timedelta(minutes=30)
        end_n = start_n + timedelta(seconds=20)
        self.store.record_receipt(did_none, "succeeded", "ok")
        self.store.verify_receipt(did_none, status="verified")
        self._set_dispatch_times(
            did_none, started_at=_iso(start_n), ended_at=_iso(end_n),
            receipt_created_at=_iso(end_n), receipt_verified_at=_iso(end_n),
        )
        self.cli(
            "evidence", "record", "--dispatch", did_none, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
        )
        err_none = self.cli("evidence", "export", "--task-family", "mechanical", "--as-of", _iso(as_of), code=5)
        self.assertEqual(err_none["details"]["deadline_seconds"], [60.0, 3600.0, None])

        # Mixing distinct modes under the same deadline refuses until --mode is specified
        tid_mode = self._new_task("patch-mode")
        did_mode = self._new_dispatch(tid_mode, "patch-mode")
        start_m = as_of - timedelta(minutes=20)
        end_m = start_m + timedelta(seconds=25)
        self.store.record_receipt(did_mode, "succeeded", "ok")
        self.store.verify_receipt(did_mode, status="verified")
        self._set_dispatch_times(
            did_mode, started_at=_iso(start_m), ended_at=_iso(end_m),
            receipt_created_at=_iso(end_m), receipt_verified_at=_iso(end_m),
        )
        self.cli(
            "evidence", "record", "--dispatch", did_mode, "--unit", "writer",
            "--task-family", "mechanical", "--role", "author", "--dimension", EXECUTE,
            "--mode", "patch", "--deadline-seconds", "3600",
        )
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
    def _sample_plans(self):
        data = empty()
        add(data, "a", BUILD)
        add(data, "b", REVIEW)
        req = requirement()
        planned = plan(req, "routing-v1", data)
        self.assertEqual(planned["status"], "planned")
        data_frozen = empty()
        add(data_frozen, "a", BUILD)
        frozen = plan(req, "routing-v1", data_frozen)
        self.assertEqual(frozen["status"], "frozen")
        return planned, frozen

    def test_record_outcome_report_and_zero_dispatch_side_effects(self):
        planned, frozen = self._sample_plans()
        planned_file = self._file(planned, "planned.json")
        frozen_file = self._file(frozen, "frozen.json")
        tid = self._new_task("shadow-task")
        did = self._new_dispatch(tid, "shadow-disp")

        before_dispatches = self.store.list_dispatches()
        before_workers = self.store.list_workers()
        before_pools = self.store.list_pools()
        before_plan_text = Path(planned_file).read_text(encoding="utf-8")

        # 1. Exact hit on planned
        hit = self.cli(
            "shadow", "record", "--id", "cmp-hit", "--plan-file", planned_file,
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

        # Worker env guard & secret rejection
        with mock.patch.dict(os.environ, {"MAO_LAUNCH_TOKEN": "tok"}):
            self.cli("shadow", "record", "--plan-file", frozen_file, "--actual-frozen", code=7)
        secret_plan = dict(frozen, api_key="secret-value")
        self.cli("shadow", "record", "--plan-file", self._file(secret_plan, "sec.json"), "--actual-frozen", code=2)


class EvidenceMigrationTest(RoutingTest):
    def setUp(self):
        super().setUp()
        store = MaoStore(self.state)
        store.create_run("v9-legacy", run_id="run")
        task = store.create_task("run", "legacy", str(self.root / "TASK.md"))
        store.create_dispatch(task["task_id"], dispatch_id="existing")
        store.record_receipt("existing", "succeeded", "legacy receipt")
        store.record_failure("INFRA", "legacy infra", dispatch_id="existing")
        store.create_pool("shared", 2, per_wave_cap=4, scarcity="medium", reserve_floor=1)
        store.reserve_pool("shared", "plan-1")
        data = empty()
        add(data, "u1", BUILD, pool="shared")
        data["site"]["quota_pools"]["shared"].update(max_lanes=2, per_wave_cap=4, scarcity="medium", reserve_floor=1)
        registry.import_site(store, data["site"])

        self.copy = self.root / "v9-copy"
        self.copy.mkdir()
        self.db = self.copy / "state.db"
        with closing(sqlite3.connect(store.db_path)) as src, closing(sqlite3.connect(self.db)) as dst:
            src.backup(dst)
            dst.executescript("""
                DROP TABLE dispatch_evidence;
                DROP TABLE shadow_comparisons;
                PRAGMA user_version = 9;
            """)
            self.v9_rows = {
                name: dst.execute(f"SELECT * FROM {name}").fetchall()
                for (name,) in dst.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }

    def test_v9_to_v10_preserves_all_rows_and_double_open_is_idempotent(self):
        for _ in range(2):
            upgraded = MaoStore(self.copy)
            with closing(sqlite3.connect(self.db)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
                self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
                for table, rows in self.v9_rows.items():
                    self.assertEqual(conn.execute(f"SELECT * FROM {table}").fetchall(), rows)
            self.assertTrue(MaoStore.inspect_upgrade_conflicts(self.copy)["already_current"])
            self.assertEqual(upgraded.get_pool("shared")["active_units"], 1)

    def test_v10_incomplete_migration_rolls_back_and_recover_upgrade_succeeds(self):
        partial = tuple(sql for sql in _SCHEMA_STATEMENTS if "idx_shadow_comparisons_task" not in sql)
        with mock.patch("mao.db._SCHEMA_STATEMENTS", partial), self.assertRaises(MaoError):
            MaoStore(self.copy)
        info = MaoStore.inspect_upgrade_conflicts(self.copy)
        self.assertEqual(info["schema_version"], 9)
        self.assertEqual(info["missing_tables"], ["dispatch_evidence", "shadow_comparisons"])

        # Foreign key check fails closed before version stamp
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("UPDATE pool_reservations SET pool_id = 'ghost'")
            conn.commit()
        with self.assertRaises(MaoError):
            MaoStore(self.copy)
        with closing(sqlite3.connect(self.db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 9)
            conn.execute("UPDATE pool_reservations SET pool_id = 'shared'")
            conn.commit()

        self.state = self.copy
        recovered = self.cli("db", "recover-upgrade")
        self.assertEqual(recovered["schema_version"], SCHEMA_VERSION)
        with closing(sqlite3.connect(self.db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            for table, rows in self.v9_rows.items():
                self.assertEqual(conn.execute(f"SELECT * FROM {table}").fetchall(), rows)
