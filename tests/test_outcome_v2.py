"""Outcome-v2 settlement and upgrade coverage with local, deterministic fixtures."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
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
from mao.evidence import compute_stats
from mao.models import SCHEMA_VERSION, utc_now_iso
from mao.one import finish_dispatch
from mao.outcome import canonical_task_spec, digest
from mao.shadow import show_comparison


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
