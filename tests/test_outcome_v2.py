"""Outcome-v2 settlement and upgrade coverage with local, deterministic fixtures."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from mao.cli import main
from mao._supervisor import reconcile_stranded_worker, settle_exited_worker
from mao.adapters import render_launch_spec
from mao.db import (
    MaoStore,
    _OUTCOME_SCHEMA_STATEMENTS,
    _SCHEMA_STATEMENTS,
    _V11_DISPATCHES_TABLE_SQL,
    _V11_WORKERS_TABLE_SQL,
    _inspect_schema_gaps_conn,
)
from mao.effects import EffectService
from mao.errors import BlockedError, ConflictError, MaoError, NotFoundError, SafetyError, ValidationError
from mao.evidence import compute_stats, record_evidence
from mao.models import SCHEMA_VERSION, utc_now_iso
from mao.one import finish_dispatch
from mao.outcome import canonical_task_spec, digest
from mao.shadow import show_comparison
from mao.worker import WorkerManager


class OutcomeV2Fixture(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for key in ("MAO_DISPATCH_ID", "MAO_LAUNCH_TOKEN", "MAO_TASK_ID"):
            os.environ.pop(key, None)
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = MaoStore(self.root / "state")
        self.run_id = self.store.create_run("outcomes", run_id="run")["run_id"]
        self.a = self.task("upstream")
        legacy = self.store.create_dispatch(self.a)
        self.store.record_receipt(legacy["dispatch_id"], "succeeded", "upstream output")
        self.b = self.task("author", [self.a])
        self.c = self.task("downstream", [self.b])

    def task(self, name, deps=None):
        folder = self.root / name
        folder.mkdir()
        brief = folder / "TASK.md"
        brief.write_text("original task brief\n", encoding="utf-8")
        return self.store.create_task(
            self.run_id, name, str(brief), task_id=name, depends_on=deps,
        )["task_id"]

    def spec(self, *, ref="workspace", kind="task_dir", **fields):
        return {
            "family": "research",
            "workspace": {"kind": kind, "ref": ref, "access": "write"},
            "required_outcomes": [{"id": "evidence", "kind": "data", "params": {}}],
            "checks": [{"id": "peer", "kind": "reviewer", "required": True}],
            **fields,
        }

    def attempt(self, spec=None, *, task_id=None, work_id="workspace", dispatch_id=None):
        task_id = task_id or self.b
        spec = self.spec(ref=work_id) if spec is None else spec
        self.store.set_task_spec(task_id, spec)
        try:
            self.store.get_workspace(work_id)
        except NotFoundError:
            self.store.register_workspace(work_id, spec["workspace"]["kind"], str(self.root / task_id))
        return self.store.create_dispatch(
            task_id, protocol="outcome-v2", workspace_id=work_id, dispatch_id=dispatch_id,
        )

    def start(self, dispatch):
        return self.store.register_worker(
            dispatch["dispatch_id"], adapter="codex", workdir=dispatch["task_dir"],
            command=["fixture"], log_file=str(self.root / "worker.log"), status="running",
        )

    def exit(self, dispatch, status="exited", code=0, confirmed=True):
        claimed, _ = self.store.claim_worker_terminal(
            dispatch["dispatch_id"], status, exit_code=code, termination_reason="normal_exit",
            exit_confirmed_at=utc_now_iso() if confirmed else None,
            termination_pending=status == "exited" and not confirmed,
        )
        self.assertTrue(claimed)

    def receipt(self, dispatch, status="succeeded"):
        return self.store.record_receipt(
            dispatch["dispatch_id"], status, "worker claim", launch_token=dispatch["launch_token"],
        )

    def declare(self, dispatch, completion="complete", items=None):
        return self.store.declare_outcome(
            dispatch["dispatch_id"], completion, {"items": [{"id": "evidence"}] if items is None else items},
            launch_token=dispatch["launch_token"],
        )

    def observe(self, dispatch, payload=None, **kwargs):
        return self.store.observe_outcome(
            dispatch["dispatch_id"], "evidence", "fixture", "1",
            {"value": 42} if payload is None else payload, **kwargs,
        )

    def review(self, dispatch, reviewer="independent-peer", verdict="pass"):
        current = self.store.get_outcome(dispatch["dispatch_id"])
        return self.store.review_outcome(
            dispatch["dispatch_id"], "peer", current["subject_digest"], reviewer, verdict, notes="recomputed",
        )

    def seal(self, dispatch):
        return self.store.get_outcome(dispatch["dispatch_id"])["candidate_seal"]

    def finish(self, dispatch, *, seal=None, notes="independently checked"):
        return self.store.finish_outcome_dispatch(
            dispatch["dispatch_id"], seal=seal or self.seal(dispatch), notes=notes,
        )

    def settled_evidence(self, dispatch, *, completion="complete", payload=None):
        self.start(dispatch)
        self.receipt(dispatch)
        self.exit(dispatch)
        self.declare(dispatch, completion)
        self.observe(dispatch, payload)
        self.review(dispatch)

    def snapshot(self):
        with self.store._connect() as conn:
            return {
                table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                for table in (
                    "runs", "tasks", "dispatches", "workers", "workspace_claims", "workspaces", "receipts",
                    "outcomes", "observations", "reviews", "effect_intents", "effect_events", "messages",
                    "outcome_settlements",
                )
            }

    def assert_blocked(self, error, operation, *, message=None):
        before = self.snapshot()
        with self.assertRaisesRegex(error, message or ".+"):
            operation()
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.store.get_task(self.c)["status"], "pending")

    def cli(self, *args, code=0):
        out = StringIO()
        with redirect_stdout(out), redirect_stderr(out):
            exit_code = main(["--state-dir", str(self.store.state_dir), "--json", *args])
        self.assertEqual(exit_code, code, out.getvalue())
        return json.loads(out.getvalue())


class OutcomeV2Tests(OutcomeV2Fixture):
    def test_exit_reconciles_once_and_rejected_worker_and_workspace_release(self):
        for path in ("supervisor", "stranded"):
            with self.subTest(path=path):
                workspace = f"workspace-{path}"
                dispatch = self.attempt(task_id=self.task(path), work_id=workspace)
                key = dispatch["dispatch_id"]
                worker = self.start(dispatch)
                receipt = Path(dispatch["task_dir"]) / f"{key}.receipt.json"
                receipt.write_text("{malformed", encoding="utf-8")
                if path == "supervisor":
                    settle_exited_worker(
                        self.store, worker_id=worker["worker_id"], exit_code=1,
                        receipt_file=str(receipt), exit_confirmed_at=utc_now_iso(),
                    )
                else:
                    self.exit(dispatch, code=1)
                    self.assertTrue(reconcile_stranded_worker(self.store, key)["reconciled"])
                with patch("mao._supervisor.ingest_receipt_file_if_present") as ingest:
                    self.assertFalse(reconcile_stranded_worker(self.store, key)["reconciled"])
                    ingest.assert_not_called()
                with self.assertRaises(ConflictError):
                    WorkerManager(self.store).release_worker(key)
                self.store.reject_dispatch(key, reason="worker failed")
                self.assertEqual(WorkerManager(self.store).release_worker(key)["status"], "released")
                released = self.store.release_workspace(workspace, key, dispatch["generation"])
                self.assertEqual(released["state"], "released")
                self.assertEqual(self.store.get_task(self.c)["status"], "pending")

    def test_rejected_worker_can_be_released_after_confirmed_exit(self):
        dispatch = self.attempt()
        self.start(dispatch)
        self.exit(dispatch)
        key = dispatch["dispatch_id"]
        self.store.reject_dispatch(key, reason="worker failed")
        self.assertEqual(WorkerManager(self.store).release_worker(key)["status"], "released")
        self.assertEqual(self.store.release_workspace("workspace", key, dispatch["generation"])["state"], "released")

    def test_workspace_release_retires_worker_and_rolls_back_on_conflict(self):
        dispatch = self.attempt()
        self.start(dispatch)
        self.exit(dispatch)
        key = dispatch["dispatch_id"]
        self.store.reject_dispatch(key, reason="independently rejected")

        def release():
            return self.store.release_workspace("workspace", key, dispatch["generation"])

        def fail_after_worker_release(*args):
            self.assertEqual(self.store.get_worker(key)["status"], "released")
            raise ConflictError("fixture workspace release conflict")

        with patch.object(self.store, "_release_workspace_conn", side_effect=fail_after_worker_release):
            self.assert_blocked(ConflictError, release, message="fixture workspace release conflict")
        self.assertEqual(self.store.get_worker(key)["status"], "exited")
        self.assertEqual(release()["state"], "released")
        self.assertEqual(self.store.get_worker(key)["status"], "released")

    def test_reconcile_stopped_and_timed_out_outcome_workers_once(self):
        for status, reason in (("stopped", "stopped_by_coordinator"), ("timed_out", "timeout")):
            with self.subTest(status=status):
                dispatch = self.attempt(task_id=self.task(status), work_id=status)
                key = dispatch["dispatch_id"]
                self.start(dispatch)
                claimed, _ = self.store.claim_worker_terminal(
                    key, status, termination_reason=reason, exit_confirmed_at=utc_now_iso(),
                )
                self.assertTrue(claimed)
                result = reconcile_stranded_worker(self.store, key)
                self.assertTrue(result["reconciled"])
                self.assertEqual(result["dispatch"]["status"], "unverified")
                self.assertEqual(result["worker"]["status"], status)
                snapshot = self.snapshot()
                self.assertFalse(reconcile_stranded_worker(self.store, key)["reconciled"])
                self.assertEqual(self.snapshot(), snapshot)

    def assert_startup_failure_reconciles_once(self, key, reason, question):
        worker = self.store.get_worker(key)
        self.assertEqual((worker["status"], worker["termination_reason"]), ("exited", reason))
        self.assertIsNone(self.store.get_dispatch(key)["ended_at"])
        self.assertEqual(self.store.get_question(question["question_id"])["status"], "pending")
        manager = WorkerManager(self.store)
        refreshed = manager.refresh_active_workers(self.run_id)
        self.assertIn(key, [result["worker"]["dispatch_id"] for result in refreshed])
        dispatch = self.store.get_dispatch(key)
        self.assertEqual(dispatch["status"], "unverified")
        self.assertIsNotNone(dispatch["ended_at"])
        self.assertEqual(dispatch["ended_at"], worker["ended_at"])
        closed = self.store.get_question(question["question_id"])
        self.assertEqual((closed["status"], closed["closed_at"]), ("closed", dispatch["ended_at"]))
        self.assertEqual(self.store.get_task(self.c)["status"], "pending")
        with patch.object(self.store, "_connect", wraps=self.store._connect) as connect:
            self.assertEqual(manager.refresh_active_workers(self.run_id), [])
            self.assertFalse(reconcile_stranded_worker(self.store, key)["reconciled"])
            self.assertFalse(any(call.kwargs.get("write") for call in connect.call_args_list))

    def test_spawn_failure_reconciles_via_worker_refresh_once(self):
        self.store.set_task_spec(self.b, self.spec())
        self.store.register_workspace("workspace", "task_dir", str(self.root / self.b))
        questions = []

        def ask_before_launch(_worker, dispatch, _launch):
            questions.append(self.store.ask_question(
                self.run_id, "Proceed?", dispatch_id=dispatch["dispatch_id"],
            )["question"])

        with patch("mao.worker.subprocess.Popen", side_effect=OSError("fixture spawn failure")) as popen:
            with self.assertRaisesRegex(OSError, "fixture spawn failure"):
                WorkerManager(self.store).start_worker(
                    self.b, adapter="codex", binary="/bin/true", protocol="outcome-v2",
                    workspace_id="workspace", dispatch_id="spawn-failure",
                    on_worker_registered=ask_before_launch,
                )
        popen.assert_called_once()
        question, = questions
        self.assert_startup_failure_reconciles_once("spawn-failure", "spawn_failed", question)

    def test_other_startup_failures_reconcile_once(self):
        for reason in ("supervisor_crashed", "startup_timeout"):
            with self.subTest(reason=reason):
                dispatch = self.attempt(task_id=self.task(reason), work_id=reason)
                self.start(dispatch)
                key = dispatch["dispatch_id"]
                question = self.store.ask_question(self.run_id, "Proceed?", dispatch_id=key)["question"]
                self.store.settle_worker_and_dispatch(
                    key, "exited", dispatch_status="failed", termination_reason=reason,
                )
                self.assert_startup_failure_reconciles_once(key, reason, question)

    def test_reconcile_outcome_receipt_uses_frozen_launch_path(self):
        dispatch = self.attempt()
        key = dispatch["dispatch_id"]
        launch = render_launch_spec(
            adapter="codex", protocol="outcome-v2", dispatch_id=key, task_id=self.b, run_id=self.run_id,
            brief_path=dispatch["brief_path"], task_dir=dispatch["task_dir"], workdir=dispatch["task_dir"],
            state_dir=str(self.store.state_dir), launch_token=dispatch["launch_token"],
            outcome_binding_hash=dispatch["launch_spec_hash"], stall_timeout_sec=300,
        )
        self.store.register_worker(
            key, adapter="codex", workdir=launch.workdir, log_file=launch.log_file, status="running",
            command=launch.exec_command, launch_spec=launch, stall_timeout_sec=launch.stall_timeout_sec,
        )
        receipt = Path(launch.receipt_file)
        receipt.parent.mkdir(parents=True)
        receipt.write_text(json.dumps({
            "dispatch_id": key, "launch_token": dispatch["launch_token"], "outcome": "succeeded",
            "summary": "recorded before supervisor loss",
        }))
        self.exit(dispatch)
        reconciled = reconcile_stranded_worker(self.store, key)
        self.assertTrue(reconciled["reconciled"])
        self.assertEqual(reconciled["dispatch"]["receipt"]["summary"], "recorded before supervisor loss")
        self.assertEqual(reconciled["dispatch"]["status"], "unverified")

    def test_existing_custom_profile_spec_can_be_replayed_and_retried(self):
        spec = self.spec(profile="legacy-custom")
        with patch("mao.db.task_profiles.validate_profile"):
            dispatch = self.attempt(spec)
        self.assertEqual(self.store.set_task_spec(self.b, spec)["version"], dispatch["spec_version"])
        self.start(dispatch)
        self.exit(dispatch)
        key = dispatch["dispatch_id"]
        self.store.reject_dispatch(key, reason="retry fixture")
        self.store.release_workspace("workspace", key, dispatch["generation"])
        retry = self.store.create_dispatch(
            self.b, protocol="outcome-v2", workspace_id="workspace", retry_of=key,
            change_summary="retry with frozen custom profile", spec_version=dispatch["spec_version"],
        )
        self.assertEqual(retry["spec_sha"], dispatch["spec_sha"])
        migrated = self.store.set_task_spec(self.b, self.spec())
        self.assertEqual(migrated["version"], dispatch["spec_version"] + 1)
        self.assertNotIn("profile", migrated["spec"])

    def test_outcome_v2_early_receipt_does_not_disable_stall_detection(self):
        dispatch = self.attempt()
        worker = self.start(dispatch)
        self.receipt(dispatch)
        claimed, stalled = self.store.claim_worker_stall(worker["worker_id"])
        self.assertTrue(claimed)
        self.assertEqual(stalled["status"], "stalled")
        self.assertEqual(self.store.get_task(self.c)["status"], "pending")

    def test_no_op_requires_zero_change_for_every_output(self):
        dispatch = self.attempt(self.spec(
            allow_no_op=True, required_outcomes=[{"id": item, "kind": "data"} for item in ("evidence", "other")],
        ))
        key = dispatch["dispatch_id"]
        self.start(dispatch)
        self.receipt(dispatch)
        self.exit(dispatch)
        self.declare(dispatch, "no_op", items=[{"id": "evidence"}, {"id": "other"}])
        self.observe(dispatch, {"no_change": True})
        self.store.observe_outcome(key, "other", "fixture", "1", {"no_change": False})
        self.review(dispatch)
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="zero change")
        self.store.observe_outcome(key, "other", "fixture", "1", {"no_change": True})
        self.review(dispatch)
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")

    def test_outcome_v2_evidence_counts_independent_failures_in_their_dimensions(self):
        from mao.registry import import_site
        from mao.selector import beta_lower
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        cases = ("accepted", "rejected", "review_failed", "timeout", "crash", "ledger", "worker_claim")
        for case in cases:
            task = self.task(case)
            dispatch = self.attempt(task_id=task, work_id=case)
            key = dispatch["dispatch_id"]
            record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                            role="author", dimension=BUILD)
            if case in ("accepted", "rejected", "review_failed"):
                self.settled_evidence(dispatch)
                if case == "accepted":
                    self.finish(dispatch)
                elif case == "rejected":
                    self.store.reject_dispatch(key, reason="independently rejected")
                else:
                    self.review(dispatch, verdict="fail")
            else:
                self.start(dispatch)
                self.receipt(dispatch, "failed" if case == "worker_claim" else "succeeded")
                if case == "ledger":
                    self.store.record_failure("CONTRACT_VIOLATION", "independent failure", dispatch_id=key)
                elif case in ("timeout", "crash"):
                    self.store.claim_worker_terminal(
                        key, "timed_out" if case == "timeout" else "exited",
                        termination_reason="timeout" if case == "timeout" else "supervisor_crashed",
                        exit_confirmed_at=utc_now_iso(),
                    )
        stats = compute_stats(self.store, task_family="research")
        for dimension, expected in {"quality": (3, 1), "compliance": (4, 3), "delivery": (2, 1)}.items():
            with self.subTest(dimension=dimension):
                result = stats[dimension]
                self.assertEqual((sum(row["n"] for row in result), sum(row["s"] for row in result)), expected)
        self.assertEqual(stats["quality"][0]["L"], beta_lower(3, 1))
        self.assertEqual(stats["compliance"][0]["violations"], 1)
        self.assertEqual(stats["compliance"][0]["compliance_rate"], 0.75)

    def test_outcome_v2_evidence_separates_each_failure_class(self):
        from mao.registry import import_site
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        accepted = self.attempt()
        record_evidence(self.store, dispatch_id=accepted["dispatch_id"], unit_id="a", task_family="research",
                        role="author", dimension=BUILD)
        self.settled_evidence(accepted)
        self.finish(accepted)

        def counts(stats, dimension):
            return tuple(sum(row[key] for row in stats[dimension]) for key in ("n", "s"))

        cases = (
            ("INFRA", (0, 0), (0, 0), (0, 0)),
            ("QUOTA", (0, 0), (0, 0), (0, 0)),
            ("TRUNCATION", (0, 0), (0, 0), (1, 0)),
            ("CONTRACT_VIOLATION", (0, 0), (1, 0), (0, 0)),
            ("QUALITY", (1, 0), (1, 1), (0, 0)),
        )
        before = compute_stats(self.store, task_family="research")
        for failure, quality, compliance, delivery in cases:
            with self.subTest(failure=failure):
                name = failure.lower().replace("_", "-")
                dispatch = self.attempt(task_id=self.task(name), work_id=name)
                key = dispatch["dispatch_id"]
                self.start(dispatch)
                record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                                role="author", dimension=BUILD)
                self.exit(dispatch, code=1)
                self.store.record_failure(failure, "independent fixture evidence", dispatch_id=key)
                after = compute_stats(self.store, task_family="research")
                for dimension, delta in (("quality", quality), ("compliance", compliance), ("delivery", delivery)):
                    self.assertEqual(counts(after, dimension), tuple(
                        total + change for total, change in zip(counts(before, dimension), delta)
                    ), dimension)
                prev_q, = before["quality"]
                q, = after["quality"]
                if failure != "QUALITY":
                    self.assertEqual(q["L"], prev_q["L"])
                    self.assertEqual(q["excluded"][failure.lower()], prev_q["excluded"][failure.lower()] + 1)
                self.assertEqual(after["compliance"][0]["violations"] - before["compliance"][0]["violations"],
                                 int(failure == "CONTRACT_VIOLATION"))
                for section, metric, owner, fclass in (
                    ("node_health", "infra_failures", "node_id", "INFRA"),
                    ("resource", "quota_failures", "pool_id", "QUOTA"),
                    ("resource", "truncation_failures", "pool_id", "TRUNCATION"),
                ):
                    old = next(row[metric] for row in before[section] if row[owner] == "a")
                    new = next(row[metric] for row in after[section] if row[owner] == "a")
                    self.assertEqual(new - old, int(failure == fclass), metric)
            before = after

    def test_outcome_v2_evidence_separates_terminal_worker_signals(self):
        from mao.registry import import_site
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        cases = (
            ("spawn_failed", "exited", "infra"),
            ("supervisor_crashed", "exited", "infra"),
            ("startup_timeout", "exited", "truncation"),
            ("timeout", "timed_out", "truncation"),
            ("stopped_by_coordinator", "stopped", "unverified"),
        )
        for reason, status, excluded in cases:
            with self.subTest(reason=reason):
                name = reason.replace("_", "-")
                dispatch = self.attempt(task_id=self.task(name), work_id=name)
                key = dispatch["dispatch_id"]
                self.start(dispatch)
                record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                                role="author", dimension=BUILD, mode=name)
                self.store.claim_worker_terminal(key, status, termination_reason=reason)
                if reason == "supervisor_crashed":
                    self.store.record_failure("INFRA", "already classified", dispatch_id=key)
                self.store.reject_dispatch(key, reason="close terminated attempt")
                stats = compute_stats(self.store, task_family="research", mode=name)
                q, = stats["quality"]
                self.assertEqual((q["n"], q["s"], q["excluded"][excluded]), (0, 0, 1))
                self.assertEqual(stats["compliance"], [])
                if excluded == "truncation":
                    delivery, = stats["delivery"]
                    self.assertEqual((delivery["n"], delivery["s"], delivery["diagnostics"]["truncated_count"]),
                                     (1, 0, 1))
                    self.assertEqual(delivery["diagnostics"]["startup_rate"], float(reason == "timeout"))
                else:
                    self.assertEqual(stats["delivery"], [])

        stats = compute_stats(self.store, task_family="research")
        node = next(row for row in stats["node_health"] if row["node_id"] == "a")
        pool = next(row for row in stats["resource"] if row["pool_id"] == "a")
        self.assertEqual((node["infra_failures"], pool["truncation_failures"], pool["quota_failures"]), (2, 2, 0))

    def test_outcome_v2_evidence_read_only_codex_timeout_has_no_missing_receipt(self):
        from mao.registry import import_site
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        dispatch = self.attempt(self.spec(workspace={"kind": "task_dir", "ref": "workspace", "access": "read"}))
        key = dispatch["dispatch_id"]
        launch = render_launch_spec(
            adapter="codex", protocol="outcome-v2", dispatch_id=key, task_id=self.b, run_id=self.run_id,
            brief_path=dispatch["brief_path"], task_dir=dispatch["task_dir"], workdir=dispatch["task_dir"],
            state_dir=str(self.store.state_dir), launch_token=dispatch["launch_token"], sandbox="read-only",
            outcome_binding_hash=dispatch["launch_spec_hash"], stall_timeout_sec=300,
        )
        self.store.register_worker(
            key, adapter="codex", workdir=launch.workdir, log_file=launch.log_file, status="running",
            command=launch.exec_command, launch_spec=launch, stall_timeout_sec=launch.stall_timeout_sec,
        )
        record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                        role="author", dimension=BUILD)
        self.store.claim_worker_terminal(key, "timed_out", termination_reason="timeout")
        # The worker reason and explicit ledger refer to the same timeout.
        self.store.record_failure("TRUNCATION", "timeout", dispatch_id=key)
        stats = compute_stats(self.store, task_family="research")
        delivery, = stats["delivery"]
        self.assertEqual(delivery["diagnostics"]["missing_receipt_count"], 0)
        self.assertEqual(delivery["diagnostics"]["truncated_count"], 1)
        self.assertEqual(next(row for row in stats["resource"] if row["pool_id"] == "a")["truncation_failures"], 1)

    def test_outcome_v2_evidence_uses_the_window_for_each_dimension(self):
        from mao.registry import import_site
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        dispatch = self.attempt()
        key = dispatch["dispatch_id"]
        record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                        role="author", dimension=BUILD)
        self.settled_evidence(dispatch)
        self.finish(dispatch)
        self.store.record_failure("QUOTA", "prior quota", dispatch_id=key)
        self.store.record_failure("CONTRACT_VIOLATION", "later violation", dispatch_id=key)
        as_of = datetime.fromisoformat(utc_now_iso().replace("Z", "+00:00"))
        future = as_of + timedelta(days=1)
        with self.store._connect(write=True) as conn:
            conn.execute("UPDATE failure_ledger SET created_at = ? WHERE failure_class = 'QUOTA' AND dispatch_id = ?",
                         ((as_of - timedelta(days=61)).isoformat(), key))
            conn.execute("UPDATE failure_ledger SET created_at = ? "
                         "WHERE failure_class = 'CONTRACT_VIOLATION' AND dispatch_id = ?", (future.isoformat(), key))

        stats = compute_stats(self.store, task_family="research", as_of=as_of.isoformat())
        for dimension in ("quality", "compliance", "delivery"):
            sample, = stats[dimension]
            self.assertEqual((sample["n"], sample["s"]), (1, 1), dimension)
        later = compute_stats(self.store, task_family="research", as_of=future.isoformat())
        q, = later["quality"]
        self.assertEqual((q["n"], q["s"], q["excluded"]["contract_violation"]), (0, 0, 1))
        compliance, = later["compliance"]
        self.assertEqual((compliance["n"], compliance["s"], compliance["violations"]), (1, 0, 1))
        delivery, = later["delivery"]
        self.assertEqual((delivery["n"], delivery["s"]), (1, 1))

    def test_outcome_v2_evidence_excludes_attempts_without_required_checks(self):
        from mao.registry import import_site
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        for case in ("accepted", "rejected", "timeout", "ledger"):
            with self.subTest(case=case):
                dispatch = self.attempt(
                    self.spec(ref=case, checks=[{"id": "peer", "kind": "reviewer", "required": False}]),
                    task_id=self.task(case), work_id=case,
                )
                key = dispatch["dispatch_id"]
                record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                                role="author", dimension=BUILD)
                self.start(dispatch)
                if case == "accepted":
                    self.receipt(dispatch)
                    self.exit(dispatch)
                    self.declare(dispatch)
                    self.observe(dispatch)
                    self.assertEqual(self.finish(dispatch)["decision"], "accepted")
                elif case == "rejected":
                    self.exit(dispatch)
                    self.store.reject_dispatch(key, reason="independently rejected")
                elif case == "timeout":
                    self.exit(dispatch, status="timed_out")
                else:
                    self.store.record_failure("CONTRACT_VIOLATION", "independent failure", dispatch_id=key)

                stats = compute_stats(self.store, task_family="research")
                for dimension in ("quality", "compliance", "delivery"):
                    self.assertEqual(sum(row["n"] for row in stats[dimension]), 0, dimension)

    def test_outcome_v2_evidence_keeps_failed_review_after_subject_changes(self):
        from mao.registry import import_site
        from tests.test_selector import BUILD, pair

        import_site(self.store, pair()["site"])
        dispatch = self.attempt()
        key = dispatch["dispatch_id"]
        record_evidence(self.store, dispatch_id=key, unit_id="a", task_family="research",
                        role="author", dimension=BUILD)
        self.settled_evidence(dispatch)
        failure = self.review(dispatch, verdict="fail")

        def assert_failed_sample(*, as_of=None, accepted=False):
            stats = compute_stats(self.store, task_family="research", as_of=as_of)
            q, = stats["quality"]
            self.assertEqual((q["n"], q["s"]), (1, 0))
            compliance, = stats["compliance"]
            self.assertEqual((compliance["n"], compliance["s"], compliance["violations"]), (1, 1, 0))
            if accepted:
                delivery, = stats["delivery"]
                self.assertEqual((delivery["n"], delivery["s"]), (1, 1))
            else:
                self.assertEqual(stats["delivery"], [])

        assert_failed_sample(as_of=failure["created_at"])
        self.observe(dispatch, {"value": 43})
        self.assertNotEqual(self.store.get_outcome(key)["subject_digest"], failure["subject_digest"])
        with self.subTest(phase="reobserved"):
            assert_failed_sample(as_of=failure["created_at"])
        with self.subTest(phase="current"):
            assert_failed_sample()
        self.review(dispatch)
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")
        with self.subTest(phase="accepted"):
            assert_failed_sample(accepted=True)

    def test_f01_g01_generic_families_round_trip_and_finish(self):
        for family, kind in (
            ("coding", "patch"), ("research", "report"), ("batch", "data"), ("ops", "verification"),
            ("comms", "external_state"), ("review", "decision"), ("media", "mixed"),
            ("long-running", "checkpoint"), ("custom.family", "structured"),
        ):
            with self.subTest(family=family):
                task_id = self.task(family.replace(".", "-"))
                spec = self.spec(
                    family=family, required_outcomes=[{"id": "evidence", "kind": kind}],
                )
                work_id = f"w-{task_id}"
                spec["workspace"]["ref"] = work_id
                dispatch = self.attempt(spec, task_id=task_id, work_id=work_id)
                canonical, sha = canonical_task_spec(spec)
                stored = self.store.get_task_spec(task_id, 1)
                self.assertEqual((stored["spec_json"], stored["spec_sha"]), (canonical, sha))
                self.assertEqual(canonical_task_spec(stored["spec"]), (canonical, sha))
                self.settled_evidence(dispatch)
                self.assertEqual(self.finish(dispatch)["decision"], "accepted")
                self.assertIsNone(self.store.get_task(task_id)["result_file"])

    def test_n01_n02_invalid_specs_leave_no_rows(self):
        valid = self.spec()
        invalid = [
            {**valid, "unknown": True},
            {k: v for k, v in valid.items() if k != "required_outcomes"},
            {**valid, "allow_no_op": 1},
            {**valid, "risk": "guess"},
            {**valid, "required_outcomes": valid["required_outcomes"] * 2},
            {**valid, "checks": [{"id": "peer", "kind": "reviewer", "required": "true"}]},
            {**valid, "workspace": {**valid["workspace"], "allow_shell": True}},
            {**valid, "required_outcomes": [{"id": "evidence", "kind": "data", "params": {"x": float("nan")}}]},
            {**valid, "effects": [{"id": "e", "kind": "mock", "target": "x", "action": "update", "risk": "high"}]},
            {**valid, "allow_no_op": True, "checks": []},
            '{"family":"research","family":"coding"}',
            json.dumps(valid).replace('"params": {}', '"params": {"x":1,"x":2}'),
        ]
        for spec in invalid:
            with self.subTest(spec=spec), self.assertRaises(ValidationError):
                self.store.set_task_spec(self.b, spec)
        with self.store._connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM task_specs").fetchone()[0], 0)

    def test_f02_frozen_spec_brief_and_dispatch_request_replay(self):
        self.store.set_task_spec(self.b, self.spec(), version=1)
        self.store.register_workspace("workspace", "task_dir", str(self.root / self.b))
        args = (
            "dispatch", "create", "--task", self.b, "--protocol", "outcome-v2",
            "--spec-version", "1", "--workspace-id", "workspace", "--request-id", "attempt",
        )
        first = self.cli(*args)
        with self.assertRaises(ConflictError):
            self.store.set_task_spec(self.b, self.spec(family="different"), version=1)
        second = self.store.set_task_spec(self.b, self.spec(family="different"))
        self.assertEqual(second["version"], 2)
        replayed = self.cli(*args)
        self.assertTrue(replayed.pop("replayed"))
        self.assertEqual(replayed, first)
        self.settled_evidence(first)
        Path(first["brief_path"]).write_text("changed", encoding="utf-8")
        self.assert_blocked(ConflictError, lambda: self.finish(first), message="brief or launch")
        self.assertEqual(self.store.get_dispatch(first["dispatch_id"])["spec_sha"], first["spec_sha"])

    def test_r01_receipt_succeeded_or_failed_is_only_a_claim(self):
        for receipt_status in ("succeeded", "failed"):
            with self.subTest(status=receipt_status):
                dispatch = self.attempt()
                self.start(dispatch)
                before = self.snapshot()
                recorded = self.receipt(dispatch, receipt_status)
                after = self.snapshot()
                self.assertEqual(recorded["receipt"]["outcome"], receipt_status)
                self.assertEqual(recorded["unblocked_tasks"], [])
                self.assertIsNone(recorded["message"])
                self.assertEqual({k: v for k, v in after.items() if k != "receipts"},
                                 {k: v for k, v in before.items() if k != "receipts"})
                self.assertEqual(self.store.recompute_readiness(self.run_id), [])
                self.exit(dispatch)
                self.store.reject_dispatch(dispatch["dispatch_id"], reason="fixture cleanup")
                self.store.release_workspace("workspace", dispatch["dispatch_id"], dispatch["generation"])

    def test_n05_receipt_token_missing_and_wrong(self):
        dispatch = self.attempt()
        for token in (None, "", "wrong", "错误"):
            with self.subTest(token=token):
                self.assert_blocked(
                    ValidationError,
                    lambda: self.store.record_receipt(dispatch["dispatch_id"], "succeeded", "claim", launch_token=token),
                    message="launch_token",
                )
        self.assertFalse(self.store.has_receipt(dispatch["dispatch_id"]))

    def test_n07_n15_normal_exit_is_required(self):
        for status, code, confirmed in (
            (None, None, False), ("exited", 0, False), ("exited", 1, True),
            ("stopped", 0, True), ("timed_out", 0, True), ("abandoned", 0, False),
        ):
            with self.subTest(status=status, code=code, confirmed=confirmed):
                task = self.task(f"worker-{status}-{code}-{confirmed}")
                dispatch = self.attempt(task_id=task, work_id=f"w-{task}")
                self.start(dispatch)
                self.receipt(dispatch)
                self.declare(dispatch)
                self.observe(dispatch)
                self.review(dispatch)
                if status is not None:
                    self.exit(dispatch, status, code, confirmed)
                self.assert_blocked(ConflictError, lambda: self.finish(dispatch), message="exit")

    def test_n10_n11_n12_missing_mismatched_and_error_observation(self):
        dispatch = self.attempt()
        self.start(dispatch)
        self.receipt(dispatch)
        self.exit(dispatch)
        self.declare(dispatch, items=[])
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="successful observation")
        expected = digest({"want": 1})
        self.declare(dispatch, items=[{"id": "evidence", "digest": expected}])
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="successful observation")
        self.observe(dispatch, {"wrong": True})
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="digest")
        self.assert_blocked(BlockedError, lambda: self.review(dispatch), message="observed")
        self.observe(dispatch, {"want": 1}, error="collector unavailable")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="successful observation")
        self.observe(dispatch, {"want": 1})
        self.review(dispatch)
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")

    def test_n03_outcome_inventory_is_explicit(self):
        dispatch = self.attempt()
        for items in (
            [{"id": "unknown"}], [{"id": "evidence", "kind": "unknown"}],
            [{"id": "evidence", "ref": "../bad"}], [{"id": "evidence", "ref": "/outside"}],
            [{"id": "evidence", "ref": ""}], [{"id": "evidence"}, {"id": "evidence"}],
        ):
            with self.subTest(items=items):
                self.assert_blocked(ValidationError, lambda: self.declare(dispatch, items=items))
        self.declare(dispatch)
        self.assert_blocked(
            ValidationError,
            lambda: self.store.observe_outcome(dispatch["dispatch_id"], "other", "fixture", "1", {}),
        )

    def test_v01_h02_n13_independent_current_review_and_append_only_observation(self):
        dispatch = self.attempt()
        worker = self.start(dispatch)
        self.receipt(dispatch)
        self.exit(dispatch)
        self.declare(dispatch)
        first = self.observe(dispatch)
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="passing review")
        for author in (dispatch["dispatch_id"], worker["worker_id"]):
            self.assert_blocked(ValidationError, lambda: self.review(dispatch, author), message="author")
        with patch.dict("os.environ", {"MAO_DISPATCH_ID": dispatch["dispatch_id"]}):
            self.assert_blocked(SafetyError, lambda: self.review(dispatch))
            self.assert_blocked(SafetyError, lambda: self.observe(dispatch))
        self.review(dispatch)
        old_seal = self.seal(dispatch)
        second = self.observe(dispatch)
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(first["digest"], second["digest"])
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch, seal=old_seal), message="passing review")
        self.review(dispatch, verdict="fail")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="passing review")
        self.review(dispatch, verdict="waived")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="passing review")
        self.review(dispatch)
        self.assert_blocked(ConflictError, lambda: self.finish(dispatch, seal=old_seal), message="seal")
        with self.store._connect(write=True) as conn:
            for sql in (
                "UPDATE observations SET collector = 'replacement' WHERE id = ?",
                "DELETE FROM observations WHERE id = ?",
                "INSERT OR REPLACE INTO observations SELECT * FROM observations WHERE id = ?",
            ):
                with self.assertRaisesRegex(sqlite3.IntegrityError, "append-only"):
                    conn.execute(sql, (first["id"],))
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")

    def test_n18_no_op_requires_permission_and_evidence(self):
        blocked = self.attempt()
        self.settled_evidence(blocked, completion="no_op", payload={"no_change": True})
        self.assert_blocked(BlockedError, lambda: self.finish(blocked))
        self.store.reject_dispatch(blocked["dispatch_id"], reason="no_op not permitted")
        self.store.release_workspace("workspace", blocked["dispatch_id"], blocked["generation"])
        dispatch = self.attempt(self.spec(allow_no_op=True))
        self.settled_evidence(dispatch, completion="no_op")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="zero change")
        self.observe(dispatch, {"no_change": True})
        self.review(dispatch)
        self.finish(dispatch)
        self.assertEqual(self.store.get_outcome(dispatch["dispatch_id"])["completion"], "no_op")

    def test_j01_n19_partial_reject_preserves_all_evidence(self):
        dispatch = self.attempt(self.spec(partial_policy="retry"))
        self.settled_evidence(dispatch, completion="partial")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="partial")
        self.assert_blocked(ConflictError, lambda: self.declare(dispatch, "complete"), message="partial")
        self.assert_blocked(ValidationError, lambda: self.store.reject_dispatch(dispatch["dispatch_id"], reason=" "))
        with patch.dict("os.environ", {"MAO_DISPATCH_ID": dispatch["dispatch_id"]}):
            self.assert_blocked(SafetyError, lambda: self.store.reject_dispatch(dispatch["dispatch_id"], reason="reason"))
        before = self.snapshot()
        rejected = self.store.reject_dispatch(dispatch["dispatch_id"], reason="missing half", actor="lead")
        self.assertEqual(self.store.reject_dispatch(dispatch["dispatch_id"], reason="missing half", actor="lead"), rejected)
        self.assertEqual(self.store.get_dispatch(dispatch["dispatch_id"])["status"], "failed")
        self.assertEqual(self.store.get_task(self.b)["status"], "failed")
        self.assertEqual(self.store.get_task(self.c)["status"], "pending")
        after = self.snapshot()
        for table in ("receipts", "outcomes", "observations", "reviews", "effect_events", "workspace_claims"):
            self.assertEqual(after[table], before[table])
        self.assert_blocked(ConflictError, lambda: self.observe(dispatch), message="stale or settled")

    def test_e01_n17_unknown_effect_blocks_until_independent_readback(self):
        spec = self.spec(effects=[
            {"id": "write", "kind": "mock", "action": "update", "target": "fixture", "risk": "low",
             "params": {"response": "drop"}},
        ])
        dispatch = self.attempt(spec)
        dispatch_id = dispatch["dispatch_id"]
        self.settled_evidence(dispatch)
        intent = self.store.record_effect_intent(dispatch_id, "write", "write:fixture:1")
        self.assertEqual(self.store.record_effect_intent(dispatch_id, "write", "write:fixture:1"), intent)
        self.assert_blocked(ConflictError, lambda: self.store.record_effect_intent(dispatch_id, "write", "changed"))
        self.assert_blocked(
            ConflictError, lambda: self.store.record_effect_event(dispatch_id, "write", "confirmed", "observer"),
        )
        service = EffectService(self.store)
        self.store.resolve_gate(intent["intent"]["gate_id"], "approve", resolved_by="lead")
        event = service.execute(dispatch_id, "write", "write:fixture:1")
        self.assertEqual(event["state"], "unknown")
        self.review(dispatch)
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="independent reconciliation")
        readback = service.readback(dispatch_id, "write", "write:fixture:1", reconcile=True)
        self.assertEqual(readback["state"], "confirmed")
        self.assertEqual(readback["observation_id"], readback["observation"]["id"])
        self.review(dispatch)
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")
        events = self.store.list_effects(dispatch_id)[0]["events"]
        self.assertEqual([event["state"] for event in events], ["planned", "approved", "in_flight", "unknown", "confirmed"])

    def test_h01_h03_finish_is_atomic_and_replays_same_input(self):
        dispatch = self.attempt()
        self.settled_evidence(dispatch)
        before = self.snapshot()
        with patch.object(self.store, "_send_message_conn", side_effect=RuntimeError("failure before commit")):
            self.assert_blocked(RuntimeError, lambda: self.finish(dispatch))
        self.assertEqual(self.snapshot(), before)
        seal = self.seal(dispatch)
        barrier = Barrier(2)

        def finish():
            other = MaoStore(self.store.state_dir)
            barrier.wait(timeout=5)
            return other.finish_outcome_dispatch(
                dispatch["dispatch_id"], seal=seal, notes="independently checked",
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: finish(), range(2)))
        self.assertEqual(results[0], results[1])
        self.assertEqual(results[0]["unblocked_tasks"], [self.c])
        self.assertEqual(self.store.get_task(self.b)["status"], "completed")
        self.assertEqual(self.store.get_task(self.c)["status"], "ready")
        self.assertEqual(self.store.get_outcome(dispatch["dispatch_id"])["seal"], seal)
        self.assertEqual(self.store.get_workspace("workspace")["claims"][0]["state"], "released")
        self.assertEqual(self.store.get_workspace("workspace")["generation"], 2)
        self.assertEqual(self.store.get_worker(dispatch["dispatch_id"])["status"], "released")
        after = self.snapshot()
        self.assertEqual(len(after["messages"]), len(before["messages"]) + 1)
        with self.assertRaises(ConflictError):
            self.finish(dispatch, notes="different input")
        with self.assertRaises(ConflictError):
            self.store.reject_dispatch(dispatch["dispatch_id"], reason="too late")
        self.assertEqual(self.snapshot(), after)

    def test_h02_d01_n14_gates_and_upstream_snapshot_still_apply(self):
        dispatch = self.attempt()
        self.settled_evidence(dispatch)
        gate = self.store.create_gate(self.b, "Continue?", options=["yes", "no"])
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="gates")
        with patch.dict("os.environ", {"MAO_DISPATCH_ID": dispatch["dispatch_id"]}):
            self.assert_blocked(SafetyError, lambda: self.store.resolve_gate(gate["gate_id"], "yes"))
        self.store.resolve_gate(gate["gate_id"], "yes", resolved_by="coordinator")
        self.store.update_dispatch_status(dispatch["dispatch_id"], "unverified")
        change = self.store.create_gate(self.b, "Update upstream?")
        self.store.add_dependency(self.b, self._completed_task())
        self.store.resolve_gate(change["gate_id"], "yes")
        self.assert_blocked(BlockedError, lambda: self.finish(dispatch), message="upstream")

    def _completed_task(self):
        task = self.task("extra")
        dispatch = self.store.create_dispatch(task)
        self.store.record_receipt(dispatch["dispatch_id"], "succeeded", "new upstream")
        return task

    def test_w01_n04_n06_n23_workspace_alias_conflict_and_generation(self):
        alias = self.root / "alias"
        alias.symlink_to(self.root / self.b, target_is_directory=True)
        self.store.register_workspace("one", "existing_dir", str(alias))
        self.store.register_workspace("two", "existing_dir", str(self.root / self.b))
        competing = self.task("competing")
        self.store.set_task_spec(self.b, self.spec(ref="one", kind="existing_dir"))
        self.store.set_task_spec(competing, self.spec(ref="two", kind="existing_dir"))
        barrier = Barrier(2)

        def race(task_id, workspace_id):
            other = MaoStore(self.store.state_dir)
            barrier.wait(timeout=5)
            try:
                return other.create_dispatch(task_id, protocol="outcome-v2", workspace_id=workspace_id)
            except ConflictError:
                return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(race, task, ws) for task, ws in ((self.b, "one"), (competing, "two"))]
            winners = [winner for future in futures if (winner := future.result()) is not None]
        self.assertEqual(len(winners), 1)
        dispatch = winners[0]
        attempt_id = dispatch["dispatch_id"]
        ws = dispatch["workspace_id"]
        generation = dispatch["generation"]
        self.assertEqual(self.store.claim_workspace(ws, attempt_id, generation)["state"], "active")
        self.assert_blocked(ConflictError, lambda: self.store.release_workspace(ws, attempt_id, generation))
        self.store.reject_dispatch(attempt_id, reason="retry")
        self.store.release_workspace(ws, attempt_id, generation)
        self.assertEqual(self.store.release_workspace(ws, attempt_id, generation)["state"], "released")
        rebind = self.store.register_workspace(
            ws, "existing_dir", str(self.root / competing), rebind=True, generation=generation + 1,
        )
        self.assertEqual(rebind["generation"], generation + 2)
        retry = self.store.create_dispatch(dispatch["task_id"], protocol="outcome-v2", workspace_id=ws)
        self.assertEqual(retry["generation"], rebind["generation"])
        self.assert_blocked(ConflictError, lambda: self.receipt(dispatch))
        self.assert_blocked(ConflictError, lambda: self.declare(dispatch))
        self.assert_blocked(ConflictError, lambda: self.observe(dispatch))
        self.assert_blocked(ConflictError, lambda: self.store.release_workspace(ws, attempt_id, generation))
        self.assert_blocked(ConflictError, lambda: self.store.reject_dispatch(attempt_id, reason="late"))
        self.assert_blocked(ConflictError, lambda: self.finish(dispatch, seal="a" * 64))

    def test_n08_n09_n21_n22_legacy_paths_cannot_unlock_v2(self):
        dispatch = self.attempt()
        dispatch_id = dispatch["dispatch_id"]
        worker = self.start(dispatch)
        self.receipt(dispatch)
        self.exit(dispatch)
        for attempt in (
            lambda: self.store.verify_receipt(dispatch_id, notes="old"),
            lambda: self.store.verify_task(self.b, notes="old"),
            lambda: self.store.update_dispatch_status(dispatch_id, "completed"),
            lambda: self.store.claim_dispatch_terminal(dispatch_id, "completed"),
            lambda: self.store.release_worker(worker["worker_id"], mark_exit_confirmed=True),
            lambda: self.store.complete_run(self.run_id, force=True),
            lambda: self.store.create_dispatch(self.b),
            lambda: self.store.create_dispatch(self.c),
            lambda: self.store.verify_task(self.c),
        ):
            self.assert_blocked((BlockedError, ConflictError, ValidationError), attempt)
        self.store.send_message(self.run_id, "worker_done", task_id=self.b, dispatch_id=dispatch_id,
                                payload={"verdict": "pass", "decision": "accepted"})
        self.assertEqual(self.store.get_task(self.c)["status"], "pending")
        self.assertEqual(self.store.get_task(self.b)["status"], "running")
        self.assertEqual(self.store.get_workspace("workspace")["claims"][0]["state"], "active")
        self.assertEqual(self.store.get_receipt(dispatch_id)["verification_status"], "unverified")

    def test_cli_spec_workspace_receipt_evidence_finish_and_reject(self):
        version = self.cli("task", "spec", "set", self.b, "--value", json.dumps(self.spec()))
        self.assertEqual(self.cli("task", "spec", "show", self.b)["spec_sha"], version["spec_sha"])
        self.cli("workspace", "register", "workspace", "--kind", "task_dir", "--root", str(self.root / self.b))
        dispatch = self.cli(
            "dispatch", "create", "--task", self.b, "--protocol", "outcome-v2", "--workspace-id", "workspace",
        )
        dispatch_id = dispatch["dispatch_id"]
        self.cli("workspace", "claim", "workspace", "--dispatch", dispatch_id, "--generation", "1")
        self.start(dispatch)
        receipt_file = self.root / "fixture-receipt.json"
        receipt_file.write_text(json.dumps({
            "dispatch_id": dispatch_id, "outcome": "succeeded", "launch_token": dispatch["launch_token"],
            "summary": "fixture",
        }), encoding="utf-8")
        self.cli("receipt", "ingest", "--dispatch", dispatch_id, "--file", str(receipt_file))
        self.exit(dispatch)
        self.cli(
            "outcome", "declare", dispatch_id, "--completion", "complete", "--launch-token",
            dispatch["launch_token"], "--value", '{"items":[{"id":"evidence"}]}',
        )
        args = (
            "outcome", "observe", dispatch_id, "--collector", "fixture", "--collector-version", "1",
            "--item", "evidence", "--value", '{"value":42}', "--request-id", "observe",
        )
        self.cli(*args)
        self.assertTrue(self.cli(*args)["replayed"])
        shown = self.cli("outcome", "show", dispatch_id)
        self.assertEqual(len(shown["observations"]), 1)
        self.cli(
            "outcome", "review", dispatch_id, "--check", "peer", "--subject-digest", shown["subject_digest"],
            "--reviewer", "peer-independent", "--verdict", "pass", "--notes", "reviewed",
        )
        result = self.cli(
            "dispatch", "finish", dispatch_id, "--notes", "intentional", "--seal",
            self.cli("outcome", "show", dispatch_id)["candidate_seal"],
        )
        self.assertEqual(result["unblocked_tasks"], [self.c])
        self.assertEqual(self.cli("workspace", "show", "workspace")["claims"][0]["state"], "released")
        next_dispatch = self.attempt(task_id=self.c, work_id="next")
        self.assertEqual(
            self.cli("dispatch", "reject", next_dispatch["dispatch_id"], "--reason", "fixture")["decision"],
            "rejected",
        )

    def test_finish_under_system_alias(self):
        alias = self.root / "alias"
        alias.symlink_to(self.root.resolve(), target_is_directory=True)
        result = alias / self.b / "result.md"
        result.write_text("output")
        task = self.store.create_task(self.run_id, "alias", str(result.parent / "TASK.md"),
                                      result_file=str(result))
        dispatch = self.store.create_dispatch(task["task_id"])["dispatch_id"]
        self.store.record_receipt(dispatch, "succeeded", "ready")
        with patch("mao.models._SYSTEM_ALIASES", {str(alias): str(alias.resolve())}):
            verified = finish_dispatch(self.store.state_dir, dispatch, status="verified", notes="checked")
        self.assertEqual(verified["verification_status"], "verified")

    def test_one_v1_receipt_unlocks_and_finish_still_requires_result(self):
        result_file = self.root / "legacy-result.md"
        legacy = self.store.create_task(
            self.run_id, "legacy", str(self.root / self.b / "TASK.md"), result_file=str(result_file),
        )
        dep = self.task("legacy-dependent", [legacy["task_id"]])
        dispatch = self.store.create_dispatch(legacy["task_id"])
        self.assertNotIn("spec_sha", dispatch)
        receipt = self.store.record_receipt(dispatch["dispatch_id"], "succeeded", "legacy")
        self.assertEqual(receipt["unblocked_tasks"], [dep])
        with self.assertRaises(ValidationError):
            finish_dispatch(self.store.state_dir, dispatch["dispatch_id"], status="verified", notes="checked")
        result_file.write_text("legacy output", encoding="utf-8")
        self.assertEqual(
            finish_dispatch(self.store.state_dir, dispatch["dispatch_id"], status="verified", notes="checked")[
                "verification_status"
            ],
            "verified",
        )


class MigrationTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "state.db"
        self._seed_v11()

    def _seed_v11(self):
        with closing(sqlite3.connect(self.path)) as conn:
            for ddl in _SCHEMA_STATEMENTS:
                if ddl in _OUTCOME_SCHEMA_STATEMENTS:
                    continue
                if "CREATE TABLE IF NOT EXISTS dispatches (" in ddl:
                    ddl = _V11_DISPATCHES_TABLE_SQL
                elif "CREATE TABLE IF NOT EXISTS workers (" in ddl:
                    ddl = _V11_WORKERS_TABLE_SQL
                elif "CREATE TABLE IF NOT EXISTS receipts (" in ddl:
                    ddl = ddl.replace(",\n        launch_token_sha TEXT CHECK(length(launch_token_sha) = 64)", "")
                conn.execute(ddl)
            conn.execute("PRAGMA user_version = 11")
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("INSERT INTO runs (run_id,name,status,created_at,updated_at) VALUES ('r','run','active','x','x')")
            for task_id, status in (("a", "completed"), ("b", "running"), ("c", "failed"), ("d", "dispatched")):
                conn.execute(
                    "INSERT INTO tasks (task_id,run_id,slug,title,brief_path,task_dir,status,current_dispatch_id,"
                    "created_at,updated_at) VALUES (?,'r',?,?,'/brief','/workspace',?,?, 'x','x')",
                    (task_id, task_id, task_id, status, f"d-{task_id}"),
                )
            for task_id, status in (("a", "completed"), ("b", "running"), ("c", "failed"), ("d", "unverified")):
                conn.execute(
                    "INSERT INTO dispatches (dispatch_id,task_id,run_id,attempt,task_dir,brief_path,status,"
                    "created_at,launch_token) VALUES (?,?,'r',1,'/workspace','/brief',?,'x','fixed')",
                    (f"d-{task_id}", task_id, status),
                )
            conn.execute("INSERT INTO task_dependencies VALUES ('b','a')")
            conn.execute(
                "INSERT INTO receipts (receipt_id,dispatch_id,task_id,run_id,outcome,summary,created_at) "
                "VALUES ('ra','d-a','a','r','succeeded','old claim','x')"
            )
            conn.execute(
                "INSERT INTO workers (worker_id,dispatch_id,task_id,run_id,adapter,workdir,timeout_sec,"
                "stall_timeout_sec,command_json,log_file,status,created_at) "
                "VALUES ('w','d-b','b','r','agy','/workspace',60,30,'[]','/log','running','x')"
            )
            conn.execute(
                "INSERT INTO gates (gate_id,run_id,task_id,category,question,status,created_at) "
                "VALUES ('gate','r','c','direction','why?','open','x')"
            )
            conn.execute(
                "INSERT INTO messages (message_id,run_id,task_id,dispatch_id,recipient,sender,kind,created_at) "
                "VALUES ('msg','r','a','d-a','coordinator','d-a','worker_done','x')"
            )
            conn.execute("CREATE INDEX fixture_dispatch_lookup ON dispatches(status, ended_at)")
            conn.execute("CREATE INDEX fixture_worker_lookup ON workers(adapter)")
            conn.commit()

    def _legacy_snapshot(self):
        with closing(sqlite3.connect(self.path)) as conn:
            return {
                table: conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                for table in ("tasks", "dispatches", "workers", "receipts", "task_dependencies", "gates", "messages")
            }

    def test_m01_m02_m04_v11_upgrade_preserves_rows_foreign_keys_and_indexes(self):
        before = self._legacy_snapshot()
        store = MaoStore(self.root)
        after = self._legacy_snapshot()
        for table, old in before.items():
            self.assertEqual([row[:len(old[0])] for row in after[table]], old, table)
        self.assertEqual(self._legacy_snapshot(), after)
        MaoStore(self.root)
        with store._connect(write=True) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertTrue(_inspect_schema_gaps_conn(conn)["is_complete"])
            self.assertEqual({r[0] for r in conn.execute("SELECT protocol FROM dispatches")}, {"one-v1"})
            for table in ("task_specs", "workspaces", "observations", "reviews"):
                self.assertEqual(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
            self.assertEqual(
                {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE name LIKE 'fixture_%'")},
                {"fixture_dispatch_lookup", "fixture_worker_lookup"},
            )
            conn.execute("UPDATE workers SET adapter = 'codex' WHERE worker_id = 'w'")
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE workers SET adapter = 'unknown' WHERE worker_id = 'w'")

    def test_m03_migration_failure_rolls_back_both_rebuilds(self):
        before = self._legacy_snapshot()
        original = MaoStore._rebuild_table_preserving_columns

        def fail_after_worker_rebuild(store, conn, table, ddl):
            original(store, conn, table, ddl)
            if table == "workers":
                raise RuntimeError("fixture crash")

        with patch.object(MaoStore, "_rebuild_table_preserving_columns", fail_after_worker_rebuild):
            with self.assertRaisesRegex(RuntimeError, "fixture crash"):
                MaoStore(self.root)
        with closing(sqlite3.connect(self.path)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 11)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertEqual(self._legacy_snapshot(), before)
        with MaoStore(self.root)._connect() as conn:
            self.assertTrue(_inspect_schema_gaps_conn(conn)["is_complete"])

    def test_v11_routing_and_one_v1_finish_work_after_upgrade(self):
        now = utc_now_iso()
        result = self.root / "legacy-result.md"
        result.write_text("Legacy local fixture\n")
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("UPDATE tasks SET task_dir = ?, result_file = ? WHERE task_id = 'a'",
                         (str(self.root), str(result)))
            conn.execute("UPDATE dispatches SET task_dir = ?, created_at = ?, ended_at = ? WHERE dispatch_id = 'd-a'",
                         (str(self.root), now, now))
            conn.execute("UPDATE receipts SET created_at = ? WHERE dispatch_id = 'd-a'", (now,))
            conn.execute(
                "INSERT INTO dispatch_evidence (dispatch_id, unit_id, task_family, role, dimension, created_at) "
                "VALUES ('d-a','fixture','report','author','verifiable_research',?)", (now,),
            )
            conn.execute(
                "INSERT INTO shadow_comparisons (comparison_id,task_id,dispatch_id,strategy_version,snapshot_sha256,"
                "requirement_sha256,plan_status,recommended_roles_json,actual_roles_json,exact_match,unit_match,"
                "disagreement_json,outcome,created_at) VALUES ('legacy','a','d-a','legacy',?,?,'planned',"
                "'{}','{}',1,1,'{}','verified',?)", ("a" * 64, "b" * 64, now),
            )

        store = MaoStore(self.root)
        self.assertEqual(MaoStore.inspect_upgrade_conflicts(self.root)["schema_version"], SCHEMA_VERSION)
        self.assertEqual(store.get_dispatch("d-a").get("protocol", "one-v1"), "one-v1")
        self.assertEqual(show_comparison(store, "legacy")["outcome"], "verified")
        env = {key: value for key, value in os.environ.items() if not key.startswith("MAO_")}
        with patch.dict(os.environ, env, clear=True):
            verification = finish_dispatch(self.root, "d-a", status="verified", notes="Inspected the legacy result")
        self.assertEqual(verification["verification_status"], "verified")
        quality = compute_stats(store, task_family="report")["quality"]
        self.assertEqual([(entry["n"], entry["s"]) for entry in quality], [(1, 1)])
        with store._connect() as conn:
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_m04_m05_upgraded_database_checks_v2_schema_completeness(self):
        store = MaoStore(self.root)
        with store._connect(write=True) as conn:
            conn.execute("DROP TRIGGER observations_no_update")
        info = MaoStore.inspect_upgrade_conflicts(self.root)
        self.assertFalse(info["schema_complete"])
        self.assertEqual(info["missing_triggers"], ["observations_no_update"])
        MaoStore(self.root)
        self.assertTrue(MaoStore.inspect_upgrade_conflicts(self.root)["already_current"])
        with store._connect(write=True) as conn:
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
        with self.assertRaisesRegex(MaoError, "newer than supported"):
            MaoStore(self.root)

    def test_v12_adds_launch_spec_storage_without_rebuilding_dispatches(self):
        old = self.root / "v12"
        old.mkdir()
        with closing(sqlite3.connect(old / "state.db")) as conn:
            for ddl in _SCHEMA_STATEMENTS:
                conn.execute(ddl.replace("        launch_spec_json TEXT,\n", ""))
            conn.execute("PRAGMA user_version = 12")
            conn.commit()
        with patch.object(MaoStore, "_rebuild_table_preserving_columns") as rebuild:
            store = MaoStore(old)
            rebuild.assert_not_called()
        with store._connect() as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            self.assertIn("launch_spec_json", store._table_columns(conn, "dispatches"))
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
