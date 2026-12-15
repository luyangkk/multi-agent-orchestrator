"""Tests for Orca-aligned Tier-2 orchestration semantics: circuit breaker, abandon, liveness,
progress notes, question/reply threads, cursor-based worker read, idempotency, and CLI ergonomics.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest

from mao._supervisor import is_pid_alive, settle_exited_worker, terminate_process_group
from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, ValidationError
from mao.models import ACTIVE_WORKER_STATUSES
from mao.worker import WorkerManager

REPO_ROOT = Path(__file__).resolve().parent.parent


class TestOrcaSemanticsUnit(unittest.TestCase):
    """Store and WorkerManager unit tests for Tier-2 Orca semantics."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-orca-sem-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)
        self.run = self.store.create_run(name="Semantics Run", run_id="run-sem")
        self._orphan_pids: list[int] = []

    def tearDown(self) -> None:
        for pid in self._orphan_pids:
            if is_pid_alive(pid):
                terminate_process_group(pid, pid, grace_sec=1.0)
        self._tmp.cleanup()

    def _brief(self, slug: str) -> tuple[Path, Path]:
        task_dir = self.tmp_dir / "tasks" / slug
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text(f"# {slug}\n", encoding="utf-8")
        return task_dir, brief

    # ------------------------------------------------------------------
    # 1. Dispatch Circuit Breaker & task reopen
    # ------------------------------------------------------------------

    def test_circuit_breaker_trips_at_3_infra_failures_and_reopen_resets_series(self) -> None:
        task_dir, brief = self._brief("flaky")
        task = self.store.create_task(self.run["run_id"], "flaky", str(brief), task_dir=str(task_dir))

        # Attempt 1 -> infra failure 1
        d1 = self.store.create_dispatch(task["task_id"])
        _, d1_after = self.store.claim_dispatch_terminal(
            d1["dispatch_id"], "unverified", last_failure="crash 1", increment_failure=True
        )
        self.assertEqual(d1_after["status"], "unverified")
        self.assertEqual(d1_after["failure_count"], 1)

        # Attempt 2 -> inherits failure_count=1, fails -> 2
        d2 = self.store.create_dispatch(task["task_id"], retry_of=d1["dispatch_id"])
        self.assertEqual(d2["failure_count"], 1)
        _, d2_after = self.store.claim_dispatch_terminal(
            d2["dispatch_id"], "failed", last_failure="timeout 2", increment_failure=True
        )
        self.assertEqual(d2_after["status"], "failed")
        self.assertEqual(d2_after["failure_count"], 2)

        # Attempt 3 -> inherits 2, fails -> 3 -> circuit_broken!
        d3 = self.store.create_dispatch(task["task_id"], retry_of=d2["dispatch_id"])
        self.assertEqual(d3["failure_count"], 2)
        _, d3_after = self.store.claim_dispatch_terminal(
            d3["dispatch_id"], "unverified", last_failure="crash 3", increment_failure=True
        )
        self.assertEqual(d3_after["status"], "circuit_broken")
        self.assertEqual(d3_after["failure_count"], 3)
        self.store.mark_task_failed_if_current(task["task_id"], d3["dispatch_id"])

        # Both explicit --retry-of and implicit retry are refused with BlockedError
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"], retry_of=d3["dispatch_id"])
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"])

        # Explicit reopen starts a fresh series at failure_count=0
        reopened = self.store.reopen_task(task["task_id"], notes="Fixed root cause")
        self.assertEqual(reopened["status"], "ready")
        self.assertIsNone(reopened["current_dispatch_id"])

        # Retrying the old circuit-broken dispatch STILL remains refused
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"], retry_of=d3["dispatch_id"])

        # Fresh dispatch without retry_of succeeds at failure_count=0
        d4 = self.store.create_dispatch(task["task_id"])
        self.assertIsNone(d4["retry_of"])
        self.assertEqual(d4["failure_count"], 0)
        self.assertEqual(d4["attempt"], 4)

        # Completing task then reopening demotes unstarted 'ready' downstream dependent to 'pending'
        down_dir, down_brief = self._brief("down")
        down = self.store.create_task(
            self.run["run_id"], "down", str(down_brief), task_dir=str(down_dir), depends_on=[task["task_id"]]
        )
        self.assertEqual(down["status"], "pending")
        self.store.record_receipt(d4["dispatch_id"], "succeeded", "Done")
        self.assertEqual(self.store.get_task(down["task_id"])["status"], "ready")
        self.store.reopen_task(task["task_id"], notes="Redo completed task")
        self.assertEqual(self.store.get_task(down["task_id"])["status"], "pending")

    def test_explicit_worker_failed_receipt_does_not_trip_circuit_breaker(self) -> None:
        task_dir, brief = self._brief("reported-fail")
        task = self.store.create_task(
            self.run["run_id"], "reported-fail", str(brief), task_dir=str(task_dir)
        )
        prev_id = None
        for i in range(4):
            d = self.store.create_dispatch(task["task_id"], retry_of=prev_id)
            self.store.record_receipt(d["dispatch_id"], "failed", f"Explicit report {i + 1}")
            after = self.store.get_dispatch(d["dispatch_id"])
            self.assertEqual(after["status"], "failed")
            self.assertEqual(after["failure_count"], 0)
            prev_id = d["dispatch_id"]

    def test_retry_of_enforces_current_head_breaker_and_post_reopen_reset(self) -> None:
        task_dir, brief = self._brief("retry-head")
        task = self.store.create_task(
            self.run["run_id"], "retry-head", str(brief), task_dir=str(task_dir)
        )

        # d0 superseded before start -> failure_count=0
        d0 = self.store.create_dispatch(task["task_id"])
        # d1 supersedes d0 -> fails once (failure_count=1)
        d1 = self.store.create_dispatch(task["task_id"], retry_of=d0["dispatch_id"])
        self.store.claim_dispatch_terminal(
            d1["dispatch_id"], "failed", last_failure="err 1", increment_failure=True
        )

        # Retrying superseded d0 (which has failure_count=0) must raise ConflictError
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(task["task_id"], retry_of=d0["dispatch_id"])

        # d2 retries current head d1 -> fails (failure_count=2)
        d2 = self.store.create_dispatch(task["task_id"], retry_of=d1["dispatch_id"])
        self.assertEqual(d2["failure_count"], 1)
        self.store.claim_dispatch_terminal(
            d2["dispatch_id"], "failed", last_failure="err 2", increment_failure=True
        )

        # Retrying superseded d1 while current head is d2 must raise ConflictError
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(task["task_id"], retry_of=d1["dispatch_id"])

        # d3 retries current head d2 -> trips circuit_broken (failure_count=3)
        d3 = self.store.create_dispatch(task["task_id"], retry_of=d2["dispatch_id"])
        self.assertEqual(d3["failure_count"], 2)
        _, d3_after = self.store.claim_dispatch_terminal(
            d3["dispatch_id"], "unverified", last_failure="err 3", increment_failure=True
        )
        self.assertEqual(d3_after["status"], "circuit_broken")
        self.store.mark_task_failed_if_current(task["task_id"], d3["dispatch_id"])

        # Passing an older non-broken ancestor while current head is circuit_broken MUST raise BlockedError
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"], retry_of=d1["dispatch_id"])
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"], retry_of=d2["dispatch_id"])
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"], retry_of=d0["dispatch_id"])

        # Reopen clears current_dispatch_id so a fresh series starts at 0
        self.store.reopen_task(task["task_id"], notes="Fresh retry series")
        # Retrying the old circuit-broken dispatch still raises BlockedError
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task["task_id"], retry_of=d3["dispatch_id"])
        # Retrying any pre-reopen non-broken dispatch raises ConflictError (cannot inherit stale count)
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(task["task_id"], retry_of=d1["dispatch_id"])
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(task["task_id"], retry_of=d0["dispatch_id"])

        # Fresh dispatch without retry_of succeeds at failure_count=0
        d4 = self.store.create_dispatch(task["task_id"])
        self.assertIsNone(d4["retry_of"])
        self.assertEqual(d4["failure_count"], 0)

    def test_reopen_task_guards_active_and_completed_downstream_dependents(self) -> None:
        # Build DAG: A -> B -> C and A -> D
        a_dir, a_brief = self._brief("reopen-a")
        b_dir, b_brief = self._brief("reopen-b")
        c_dir, c_brief = self._brief("reopen-c")
        d_dir, d_brief = self._brief("reopen-d")
        self.store.create_task(self.run["run_id"], "reopen-a", str(a_brief), task_dir=str(a_dir), task_id="RA")
        self.store.create_task(
            self.run["run_id"], "reopen-b", str(b_brief), task_dir=str(b_dir), depends_on=["RA"], task_id="RB"
        )
        self.store.create_task(
            self.run["run_id"], "reopen-c", str(c_brief), task_dir=str(c_dir), depends_on=["RB"], task_id="RC"
        )
        self.store.create_task(
            self.run["run_id"], "reopen-d", str(d_brief), task_dir=str(d_dir), depends_on=["RA"], task_id="RD"
        )

        # Complete RA -> RB and RD become ready, RC stays pending
        da = self.store.create_dispatch("RA")
        self.store.record_receipt(da["dispatch_id"], "succeeded", "RA done")
        self.assertEqual(self.store.get_task("RB")["status"], "ready")
        self.assertEqual(self.store.get_task("RD")["status"], "ready")

        # 1. Direct dispatched dependent (no worker yet) -> reopen MUST raise ConflictError
        db = self.store.create_dispatch("RB")
        with self.assertRaises(ConflictError) as ctx_disp:
            self.store.reopen_task("RA")
        self.assertIn("RB", ctx_disp.exception.details.get("active_dependents", []))
        with self.assertRaises(ConflictError):
            self.store.reopen_task("RA", cascade=True)
        self.assertEqual(self.store.get_task("RA")["status"], "completed")

        # 2. Direct running dependent -> reopen MUST raise ConflictError (even with cascade=True)
        wb = self.store.register_worker(
            db["dispatch_id"],
            adapter="generic",
            workdir=str(b_dir),
            command=["/bin/true"],
            log_file=str(b_dir / "rb.log"),
            status="running",
        )
        with self.assertRaises(ConflictError) as ctx_run:
            self.store.reopen_task("RA")
        self.assertIn("RB", ctx_run.exception.details.get("active_dependents", []))
        with self.assertRaises(ConflictError):
            self.store.reopen_task("RA", cascade=True)

        # Settle RB to completed -> RC becomes ready
        self.store.claim_worker_terminal(wb["worker_id"], "exited", exit_code=0, termination_reason="normal_exit")
        self.store.record_receipt(db["dispatch_id"], "succeeded", "RB done")
        self.store.verify_task("RB", "verified", notes="Checked RB")
        self.assertEqual(self.store.get_task("RC")["status"], "ready")

        # 3. Transitive active dependent RC -> reopen(RA) MUST raise ConflictError (even with cascade=True)
        dc = self.store.create_dispatch("RC")
        wc = self.store.register_worker(
            dc["dispatch_id"],
            adapter="generic",
            workdir=str(c_dir),
            command=["/bin/true"],
            log_file=str(c_dir / "rc.log"),
            status="running",
        )
        with self.assertRaises(ConflictError) as ctx_trans:
            self.store.reopen_task("RA")
        self.assertIn("RC", ctx_trans.exception.details.get("active_dependents", []))
        with self.assertRaises(ConflictError):
            self.store.reopen_task("RA", cascade=True)

        # Stop RC's worker -> RC becomes failed, RB is completed, RD is ready
        self.wm.stop_worker(wc["worker_id"], reason="Halt downstream")
        self.assertEqual(self.store.get_task("RC")["status"], "failed")

        # 4. Already-completed dependent RB -> reopen(RA) without cascade raises ConflictError
        with self.assertRaises(ConflictError) as ctx_comp:
            self.store.reopen_task("RA")
        self.assertIn("RB", ctx_comp.exception.details.get("completed_dependents", []))
        self.assertEqual(self.store.get_task("RA")["status"], "completed")
        self.assertEqual(self.store.get_task("RB")["status"], "completed")
        self.assertEqual(self.store.get_task("RD")["status"], "ready")

        # 5. Reopen with cascade=True reopens RA, resets RB (completed) and RC (failed),
        #    demotes RD (ready) to pending, and records affected dependents in info message payload.
        reopened = self.store.reopen_task("RA", notes="Revise RA deliverable", cascade=True)
        self.assertEqual(reopened["status"], "ready")
        self.assertIsNone(reopened["current_dispatch_id"])

        rb_after = self.store.get_task("RB")
        self.assertEqual(rb_after["status"], "pending")
        self.assertIsNone(rb_after["current_dispatch_id"])
        self.assertEqual(rb_after["verification_status"], "unverified")

        rc_after = self.store.get_task("RC")
        self.assertEqual(rc_after["status"], "pending")
        self.assertIsNone(rc_after["current_dispatch_id"])

        rd_after = self.store.get_task("RD")
        self.assertEqual(rd_after["status"], "pending")

        info_msgs = self.store.list_messages(run_id=self.run["run_id"], kinds=["info"])
        reopen_msg = [m for m in info_msgs if m["task_id"] == "RA"][-1]
        self.assertTrue(reopen_msg["payload"]["cascade"])
        self.assertEqual(reopen_msg["payload"]["demoted_dependents"], ["RD"])
        self.assertEqual(reopen_msg["payload"]["reopened_dependents"], ["RB", "RC"])

        # 6. Complete RA -> RB -> RC is ready, RD is ready; cascade reopens RB and demotes transitive ready RC & RD
        da2 = self.store.create_dispatch("RA")
        self.store.record_receipt(da2["dispatch_id"], "succeeded", "RA v2")
        db2 = self.store.create_dispatch("RB")
        self.assertIsNone(db2["retry_of"])
        self.store.record_receipt(db2["dispatch_id"], "succeeded", "RB v2")
        self.assertEqual(self.store.get_task("RC")["status"], "ready")
        self.assertEqual(self.store.get_task("RD")["status"], "ready")

        self.store.reopen_task("RA", notes="Revise again", cascade=True)
        self.assertEqual(self.store.get_task("RA")["status"], "ready")
        self.assertEqual(self.store.get_task("RB")["status"], "pending")
        self.assertEqual(self.store.get_task("RC")["status"], "pending")
        self.assertEqual(self.store.get_task("RD")["status"], "pending")
        reopen_msg2 = [
            m for m in self.store.list_messages(run_id=self.run["run_id"], kinds=["info"])
            if m["task_id"] == "RA"
        ][-1]
        self.assertEqual(reopen_msg2["payload"]["reopened_dependents"], ["RB"])
        self.assertEqual(set(reopen_msg2["payload"]["demoted_dependents"]), {"RC", "RD"})

    # ------------------------------------------------------------------
    # 2. Worker abandon, 3-state liveness, and next_action
    # ------------------------------------------------------------------

    def test_worker_abandon_fences_without_killing_and_projects_liveness_and_next_action(self) -> None:
        task_dir, brief = self._brief("abandon-me")
        task = self.store.create_task(
            self.run["run_id"], "abandon-me", str(brief), task_dir=str(task_dir)
        )
        disp = self.store.create_dispatch(task["task_id"])

        # Spawn a real detached sleeper process
        spawner = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import subprocess, sys; "
                    "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], "
                    "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, "
                    "start_new_session=True); "
                    "print(p.pid)"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
        live_pid = int(spawner.stdout.strip())
        self._orphan_pids.append(live_pid)

        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(task_dir / "ab.log"),
            pid=live_pid,
            pgid=live_pid,
            status="running",
        )
        # Open a question for this dispatch; abandoning must close it
        q = self.store.ask_question(
            self.run["run_id"],
            "Continue?",
            dispatch_id=disp["dispatch_id"],
            task_id=task["task_id"],
            asker=wrk["worker_id"],
        )

        # Running live worker: liveness=live, next_action=None
        st_running = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(st_running["liveness"], "live")
        self.assertIsNone(st_running["next_action"])

        # Abandon: settles worker/dispatch/task WITHOUT killing OS process
        ab = self.wm.abandon_worker(wrk["worker_id"], reason="Leaving process for manual debug")
        self.assertFalse(ab["already_settled"])
        self.assertEqual(ab["worker"]["status"], "abandoned")
        self.assertEqual(ab["worker"]["termination_reason"], "abandoned")
        self.assertEqual(self.store.get_dispatch(disp["dispatch_id"])["status"], "failed")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "failed")
        self.assertEqual(self.store.get_question(q["question"]["question_id"])["status"], "closed")
        self.assertTrue(is_pid_alive(live_pid), "abandon must NOT kill the underlying process")

        # While still alive: liveness=live, next_action=None (must NOT recommend release)
        st_ab_live = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(st_ab_live["liveness"], "live")
        self.assertIsNone(st_ab_live["next_action"])

        # After manually terminating process: liveness=exited, next_action recommends release
        terminate_process_group(live_pid, live_pid, grace_sec=1.0)
        st_ab_dead = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(st_ab_dead["liveness"], "exited")
        self.assertEqual(st_ab_dead["next_action"], ["mao", "worker", "release", wrk["worker_id"]])

        # Remote abandoned worker reports unverifiable liveness
        t2_dir, t2_brief = self._brief("remote-ab")
        t2 = self.store.create_task(self.run["run_id"], "remote-ab", str(t2_brief), task_dir=str(t2_dir))
        d2 = self.store.create_dispatch(t2["task_id"])
        w2 = self.store.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            host="gpu-box",
            workdir="/remote",
            command=["ssh", "gpu-box", "true"],
            log_file=str(t2_dir / "w2.log"),
            pid=os.getpid(),
            pgid=os.getpgrp(),
            status="running",
        )
        self.wm.abandon_worker(w2["worker_id"], reason="SSH unreachable")
        st_remote = self.wm.refresh_worker(w2["worker_id"])
        self.assertEqual(st_remote["liveness"], "unverifiable")
        self.assertIsNone(st_remote["next_action"])

    def test_remote_ssh_liveness_unverifiable_local_only_stop_and_release_force_guard(self) -> None:
        dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
        dead_proc.wait(timeout=5)
        dead_pid = dead_proc.pid

        def _make_remote_worker(slug: str, *, pid: int | None = None, status: str = "running") -> tuple[dict, dict, dict]:
            t_dir, brief = self._brief(slug)
            t = self.store.create_task(self.run["run_id"], slug, str(brief), task_dir=str(t_dir))
            d = self.store.create_dispatch(t["task_id"])
            w = self.store.register_worker(
                d["dispatch_id"],
                adapter="generic",
                host="macbook",
                workdir="/remote/work",
                command=["ssh", "macbook", "true"],
                log_file=str(t_dir / f"{slug}.log"),
                pid=pid,
                pgid=pid,
                status=status,
            )
            return t, d, w

        # 1. Remote stopped worker: local-only warning, unverifiable liveness, no release next_action,
        #    plain release refused, --force release succeeds and stays idempotent.
        _, d_stop, w_stop = _make_remote_worker("rem-stop", pid=dead_pid, status="running")
        stopped = self.wm.stop_worker(w_stop["worker_id"], reason="Operator stop")
        self.assertEqual(stopped["status"], "stopped")
        self.assertTrue(stopped.get("local_only"))
        self.assertIn("local SSH", stopped.get("warning", ""))
        stop_infos = [
            m
            for m in self.store.list_messages(run_id=self.run["run_id"], kinds=["info"])
            if m["dispatch_id"] == d_stop["dispatch_id"]
        ]
        self.assertEqual(len(stop_infos), 1)
        self.assertTrue(stop_infos[0]["payload"].get("local_only"))
        self.assertIn("unverifiable", stop_infos[0]["body"].lower())

        st_stop = self.wm.refresh_worker(w_stop["worker_id"])
        self.assertEqual(st_stop["liveness"], "unverifiable")
        self.assertIsNone(st_stop["next_action"])
        with self.assertRaises(ConflictError):
            self.wm.release_worker(w_stop["worker_id"])
        rel_stop = self.wm.release_worker(w_stop["worker_id"], force=True)
        self.assertEqual(rel_stop["status"], "released")
        # Already-released worker stays idempotent even without force=True
        rel_stop2 = self.wm.release_worker(w_stop["worker_id"])
        self.assertEqual(rel_stop2["released_at"], rel_stop["released_at"])

        # 2. Remote timed_out worker: unverifiable liveness, next_action=None, release needs force=True
        _, d_to, w_to = _make_remote_worker("rem-to", pid=dead_pid, status="running")
        self.store.settle_worker_and_dispatch(
            w_to["worker_id"],
            "timed_out",
            dispatch_status="failed",
            termination_reason="timeout",
            last_failure="Timed out",
            increment_failure=True,
        )
        st_to = self.wm.refresh_worker(w_to["worker_id"])
        self.assertEqual(st_to["liveness"], "unverifiable")
        self.assertIsNone(st_to["next_action"])
        with self.assertRaises(ConflictError):
            self.wm.release_worker(w_to["worker_id"])
        self.assertEqual(self.wm.release_worker(w_to["worker_id"], force=True)["status"], "released")

        # 3. Remote process_lost worker (local SSH died without supervisor): unverifiable, next_action=None
        _, _, w_lost = _make_remote_worker("rem-lost", pid=dead_pid, status="running")
        st_lost = self.wm.refresh_worker(w_lost["worker_id"])
        self.assertEqual(st_lost["worker"]["status"], "exited")
        self.assertEqual(st_lost["worker"]["termination_reason"], "process_lost")
        self.assertEqual(st_lost["liveness"], "unverifiable")
        self.assertIsNone(st_lost["next_action"])
        with self.assertRaises(ConflictError):
            self.wm.release_worker(w_lost["worker_id"])

        # 4. Remote normal_exit with SSH transport error (255), remote timeout (124), or signal exit (-15 / 137) -> unverifiable
        for idx, rc_val in enumerate((255, 124, -15, 137)):
            _, _, w_sig = _make_remote_worker(f"rem-sig-{idx}", pid=dead_pid, status="running")
            self.store.settle_worker_and_dispatch(
                w_sig["worker_id"],
                "exited",
                dispatch_status="unverified",
                exit_code=rc_val,
                termination_reason="normal_exit",
                last_failure="SSH dropped",
                increment_failure=True,
            )
            st_sig = self.wm.refresh_worker(w_sig["worker_id"])
            self.assertEqual(st_sig["liveness"], "unverifiable", f"rc={rc_val} must be unverifiable")
            self.assertIsNone(st_sig["next_action"])

        # 5. Remote normal_exit with clean non-signal, non-timeout exit code (0, 1) -> exited + release allowed
        for idx, rc_val in enumerate((0, 1)):
            _, _, w_ok = _make_remote_worker(f"rem-ok-{idx}", pid=dead_pid, status="running")
            self.store.settle_worker_and_dispatch(
                w_ok["worker_id"],
                "exited",
                dispatch_status="unverified",
                exit_code=rc_val,
                termination_reason="normal_exit",
                last_failure="No local receipt",
                increment_failure=True,
            )
            st_ok = self.wm.refresh_worker(w_ok["worker_id"])
            self.assertEqual(st_ok["liveness"], "exited", f"rc={rc_val} should be exited")
            self.assertEqual(st_ok["next_action"], ["mao", "worker", "release", w_ok["worker_id"]])
            rel_ok = self.wm.release_worker(w_ok["worker_id"])
            self.assertEqual(rel_ok["status"], "released")

        # 6. Remote spawn_failed (SSH never launched) -> exited + release allowed without force
        _, _, w_sf = _make_remote_worker("rem-sf", pid=None, status="starting")
        self.store.settle_worker_and_dispatch(
            w_sf["worker_id"],
            "exited",
            dispatch_status="failed",
            allowed_from=("starting",),
            exit_code=127,
            termination_reason="spawn_failed",
            last_failure="ssh not found",
            increment_failure=True,
        )
        st_sf = self.wm.refresh_worker(w_sf["worker_id"])
        self.assertEqual(st_sf["liveness"], "exited")
        self.assertEqual(st_sf["next_action"], ["mao", "worker", "release", w_sf["worker_id"]])
        self.assertEqual(self.wm.release_worker(w_sf["worker_id"])["status"], "released")

    # ------------------------------------------------------------------
    # 3. Passive progress notes
    # ------------------------------------------------------------------

    def test_passive_progress_note_refreshes_stall_and_clears_on_settlement(self) -> None:
        task_dir, brief = self._brief("prog")
        task = self.store.create_task(self.run["run_id"], "prog", str(brief), task_dir=str(task_dir))
        disp = self.store.create_dispatch(task["task_id"])
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(task_dir / "prog.log"),
            status="running",
        )
        # Mark stalled first
        self.store.claim_worker_stall(wrk["worker_id"])
        self.assertEqual(self.store.get_worker(wrk["worker_id"])["status"], "stalled")
        msg_count_before = len(self.store.list_messages(run_id=self.run["run_id"]))

        updated = self.store.record_progress_note(
            task_id=task["task_id"], note="Finished section 2/4"
        )
        self.assertEqual(updated["progress_note"], "Finished section 2/4")
        self.assertIsNotNone(updated["progress_updated_at"])
        self.assertEqual(updated["status"], "running")
        self.assertEqual(self.store.get_worker(wrk["worker_id"])["status"], "running")
        self.assertEqual(self.store.get_task(task["task_id"])["progress_note"], "Finished section 2/4")
        # Zero inbox spam!
        self.assertEqual(len(self.store.list_messages(run_id=self.run["run_id"])), msg_count_before)

        # Settlement clears progress note and forbids further notes
        self.store.record_receipt(disp["dispatch_id"], "succeeded", "All sections done")
        settled_disp = self.store.get_dispatch(disp["dispatch_id"])
        self.assertIsNone(settled_disp["progress_note"])
        self.assertIsNone(settled_disp["progress_updated_at"])
        with self.assertRaises(ConflictError):
            self.store.record_progress_note(dispatch_id=disp["dispatch_id"], note="Late note")

    # ------------------------------------------------------------------
    # 4. First-class Q&A threads + auto-close on settlement
    # ------------------------------------------------------------------

    def test_question_reply_threading_idempotency_conflict_and_auto_close(self) -> None:
        task_dir, brief = self._brief("qa")
        task = self.store.create_task(self.run["run_id"], "qa", str(brief), task_dir=str(task_dir))
        disp = self.store.create_dispatch(task["task_id"])

        asked = self.store.ask_question(
            self.run["run_id"],
            "Use Postgres or SQLite?",
            asker=disp["dispatch_id"],
            dispatch_id=disp["dispatch_id"],
            options=["postgres", "sqlite"],
        )
        q = asked["question"]
        q_msg = asked["message"]
        self.assertEqual(q["status"], "pending")
        self.assertEqual(q_msg["thread_id"], q_msg["message_id"])
        self.assertEqual(q["options"], ["postgres", "sqlite"])

        # Answer question -> links thread_id/reply_to and acks original question message
        ans = self.store.answer_question(q["question_id"], "Use SQLite", answered_by="human")
        self.assertFalse(ans["duplicate"])
        self.assertEqual(ans["question"]["status"], "answered")
        self.assertEqual(ans["question"]["answer_body"], "Use SQLite")
        self.assertEqual(ans["message"]["thread_id"], q_msg["message_id"])
        self.assertEqual(ans["message"]["reply_to"], q_msg["message_id"])
        self.assertEqual(ans["message"]["recipient"], disp["dispatch_id"])

        # Original question message is now acked
        coord_unacked = self.store.list_messages(
            run_id=self.run["run_id"], recipient="coordinator", unacked_only=True
        )
        self.assertNotIn(q_msg["message_id"], [m["message_id"] for m in coord_unacked])

        # Identical replay is idempotent; conflicting answer raises ConflictError
        dup = self.store.answer_question(q["message_id"], "Use SQLite", answered_by="human")
        self.assertTrue(dup["duplicate"])
        with self.assertRaises(ConflictError):
            self.store.answer_question(q["question_id"], "Actually Postgres", answered_by="human")

        # Second pending question auto-closes when dispatch settles via receipt
        q2 = self.store.ask_question(
            self.run["run_id"],
            "Should I add docs?",
            asker=disp["dispatch_id"],
            dispatch_id=disp["dispatch_id"],
        )["question"]
        self.store.record_receipt(disp["dispatch_id"], "succeeded", "Done")
        q2_after = self.store.get_question(q2["question_id"])
        self.assertEqual(q2_after["status"], "closed")
        self.assertIsNotNone(q2_after["closed_at"])
        with self.assertRaises(ConflictError):
            self.store.answer_question(q2["question_id"], "Yes please")

    # ------------------------------------------------------------------
    # 5. Cursor-based incremental worker read
    # ------------------------------------------------------------------

    def test_cursor_based_worker_read_pagination(self) -> None:
        task_dir, brief = self._brief("logs")
        task = self.store.create_task(self.run["run_id"], "logs", str(brief), task_dir=str(task_dir))
        disp = self.store.create_dispatch(task["task_id"])
        log_file = task_dir / "worker.log"
        log_text = "line-1\nline-2\nline-3\nline-4\nline-5\n"
        log_file.write_text(log_text, encoding="utf-8")
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(log_file),
            status="exited",
        )

        # Read in 14-byte chunks using cursor until EOF
        collected = ""
        cursor = 0
        pages = 0
        while True:
            page = self.wm.read_worker(wrk["worker_id"], cursor=cursor, max_bytes=14)
            collected += page["log_tail"]
            cursor = page["next_cursor"]
            pages += 1
            if not page["truncated"]:
                break
        self.assertGreaterEqual(pages, 2)
        self.assertEqual(collected, log_text)
        self.assertEqual(cursor, len(log_text.encode("utf-8")))

        # Cursor past EOF returns empty safely
        eof_page = self.wm.read_worker(wrk["worker_id"], cursor=9999, max_bytes=14)
        self.assertEqual(eof_page["log_tail"], "")
        self.assertFalse(eof_page["truncated"])
        self.assertEqual(eof_page["next_cursor"], len(log_text.encode("utf-8")))

    def test_cursor_based_worker_read_utf8_multibyte_lossless_pagination(self) -> None:
        task_dir, brief = self._brief("utf8-logs")
        task = self.store.create_task(self.run["run_id"], "utf8-logs", str(brief), task_dir=str(task_dir))
        disp = self.store.create_dispatch(task["task_id"])
        log_file = task_dir / "utf8.log"
        log_text = "Alpha — 中文测试 🚀🔥 Beta — 结束\n"
        log_file.write_text(log_text, encoding="utf-8")
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(log_file),
            status="exited",
        )

        # Both normal chunk size (7) and tiny sub-codepoint chunk size (2) stay lossless
        for chunk_bytes in (7, 2):
            with self.subTest(max_bytes=chunk_bytes):
                collected = ""
                cursor = 0
                steps = 0
                while True:
                    page = self.wm.read_worker(wrk["worker_id"], cursor=cursor, max_bytes=chunk_bytes)
                    self.assertNotIn("\ufffd", page["log_tail"])
                    collected += page["log_tail"]
                    self.assertGreater(page["next_cursor"], cursor)
                    cursor = page["next_cursor"]
                    steps += 1
                    self.assertLess(steps, 100)
                    if not page["truncated"]:
                        break
                self.assertEqual(collected, log_text)
                self.assertEqual(cursor, len(log_text.encode("utf-8")))

        # Invalid binary bytes still make forward progress without looping
        bin_log = task_dir / "bin.log"
        bin_log.write_bytes(b"\xff\xfe\x80\x80ok")
        t2_dir, b2 = self._brief("bin-logs")
        t2 = self.store.create_task(self.run["run_id"], "bin-logs", str(b2), task_dir=str(t2_dir))
        d2 = self.store.create_dispatch(t2["task_id"])
        w2 = self.store.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            workdir=str(t2_dir),
            command=["/bin/true"],
            log_file=str(bin_log),
            status="exited",
        )
        cur = 0
        out_str = ""
        while True:
            pg = self.wm.read_worker(w2["worker_id"], cursor=cur, max_bytes=2)
            self.assertGreater(pg["next_cursor"], cur)
            cur = pg["next_cursor"]
            out_str += pg["log_tail"]
            if not pg["truncated"]:
                break
        self.assertTrue(out_str.endswith("ok"))

    def test_question_auto_closed_on_retired_created_dispatch_and_rejected_on_settled_dispatch(
        self,
    ) -> None:
        task_dir, brief = self._brief("q-retire")
        task = self.store.create_task(self.run["run_id"], "q-retire", str(brief), task_dir=str(task_dir))

        # 1. Reopening a task retires its 'created' dispatch AND closes pending questions on it
        d1 = self.store.create_dispatch(task["task_id"])
        q1 = self.store.ask_question(
            self.run["run_id"], "Question before reopen?", dispatch_id=d1["dispatch_id"]
        )["question"]
        self.store.reopen_task(task["task_id"], notes="Retire created dispatch")
        self.assertEqual(self.store.get_dispatch(d1["dispatch_id"])["status"], "stopped")
        self.assertEqual(self.store.get_question(q1["question_id"])["status"], "closed")

        # 2. Superseding a 'created' dispatch with a newer dispatch also closes pending questions
        d2 = self.store.create_dispatch(task["task_id"])
        q2 = self.store.ask_question(
            self.run["run_id"], "Question before supersede?", dispatch_id=d2["dispatch_id"]
        )["question"]
        d3 = self.store.create_dispatch(task["task_id"], retry_of=d2["dispatch_id"])
        self.assertEqual(self.store.get_dispatch(d2["dispatch_id"])["status"], "stopped")
        self.assertEqual(self.store.get_question(q2["question_id"])["status"], "closed")

        # 3. Settling d3 then attempting to ask a question on settled dispatch raises ConflictError
        self.store.record_receipt(d3["dispatch_id"], "succeeded", "Done")
        with self.assertRaises(ConflictError):
            self.store.ask_question(
                self.run["run_id"], "Late question?", dispatch_id=d3["dispatch_id"]
            )

    def test_dead_pending_mutation_receipt_reclaim_and_worker_checkpoint_recovery(self) -> None:
        dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
        dead_proc.wait(timeout=5)
        dead_pid = dead_proc.pid

        # 1. Dead owner with no checkpointed worker -> reclaimed cleanly on retry
        payload = {"name": "Reclaimed"}
        phash = self.store._hash_mutation_payload(payload)
        conn = sqlite3.connect(str(self.state_dir / "state.db"))
        conn.execute(
            "INSERT INTO mutation_receipts (request_id, method, payload_hash, state, response_json, created_at, updated_at) "
            "VALUES (?, ?, ?, 'pending', ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            ("req-dead-empty", "run.create", phash, json.dumps({"_owner_pid": dead_pid})),
        )
        conn.commit()
        conn.close()

        # Public view hides internal _owner_pid metadata while pending
        self.assertIsNone(self.store.get_mutation_receipt("req-dead-empty")["response"])
        state, cached = self.store.begin_mutation_receipt("req-dead-empty", "run.create", payload)
        self.assertEqual(state, "started")
        self.assertIsNone(cached)
        self.store.discard_mutation_receipt("req-dead-empty")

        # 2. Dead owner AFTER worker checkpoint -> recovers existing worker without spawning duplicate
        task_dir, brief = self._brief("rec-wrk")
        task = self.store.create_task(self.run["run_id"], "rec-wrk", str(brief), task_dir=str(task_dir))
        disp = self.store.create_dispatch(task["task_id"])
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(task_dir / "rec.log"),
            status="exited",
        )
        w_payload = {"task_id": task["task_id"], "adapter": "generic"}
        w_hash = self.store._hash_mutation_payload(w_payload)
        conn = sqlite3.connect(str(self.state_dir / "state.db"))
        conn.execute(
            "INSERT INTO mutation_receipts (request_id, method, payload_hash, state, response_json, created_at, updated_at) "
            "VALUES (?, ?, ?, 'pending', ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            (
                "req-dead-wrk",
                "worker.start",
                w_hash,
                json.dumps({"_owner_pid": dead_pid, "_worker_id": wrk["worker_id"], "_launch_spec": {"adapter": "generic"}}),
            ),
        )
        conn.commit()
        conn.close()

        rec_state, rec_res = self.store.begin_mutation_receipt("req-dead-wrk", "worker.start", w_payload)
        self.assertEqual(rec_state, "completed")
        assert rec_res is not None
        self.assertEqual(rec_res["worker"]["worker_id"], wrk["worker_id"])
        self.assertEqual(self.store.get_mutation_receipt("req-dead-wrk")["state"], "completed")


class TestOrcaSemanticsCLI(unittest.TestCase):
    """CLI end-to-end tests for --request-id, Q&A, file inputs, --limit, and env fallbacks."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-orca-cli-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.tasks_dir = self.tmp_dir / "tasks"
        self.tasks_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        db_file = self.state_dir / "state.db"
        if db_file.is_file():
            try:
                store = MaoStore(self.state_dir)
                for w in store.list_workers():
                    if w["status"] in (*ACTIVE_WORKER_STATUSES, "abandoned") and is_pid_alive(w.get("pid")):
                        terminate_process_group(w.get("pid"), w.get("pgid"), grace_sec=1.0)
            except Exception:
                pass
        self._tmp.cleanup()

    def _run_mao(
        self,
        *args: str,
        expect_ok: bool = True,
        extra_env: dict[str, str] | None = None,
    ) -> tuple[int, dict | None, str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith("MAO_")}
        existing = env.get("PYTHONPATH", "")
        parts = [p for p in existing.split(os.pathsep) if p] if existing else []
        if str(REPO_ROOT) not in parts:
            parts.insert(0, str(REPO_ROOT))
        env["PYTHONPATH"] = os.pathsep.join(parts)
        if extra_env:
            env.update(extra_env)
        cmd = [sys.executable, "-m", "mao", "--json", "--state-dir", str(self.state_dir), *args]
        proc = subprocess.run(
            cmd, cwd=str(self.tmp_dir), env=env, capture_output=True, text=True, timeout=15
        )
        parsed = None
        if proc.returncode == 0 and proc.stdout.strip():
            parsed = json.loads(proc.stdout)
        elif proc.returncode != 0 and proc.stderr.strip():
            try:
                parsed = json.loads(proc.stderr)
            except json.JSONDecodeError:
                parsed = None
        if expect_ok and proc.returncode != 0:
            self.fail(f"CLI failed (rc={proc.returncode}): {cmd}\nstderr:\n{proc.stderr}")
        return proc.returncode, parsed, proc.stdout, proc.stderr

    def test_idempotency_request_id_replay_mismatch_and_request_show(self) -> None:
        _, r1, _, _ = self._run_mao(
            "run", "create", "--name", "Idem Run", "--objective", "Test", "--request-id", "req-run-1"
        )
        assert r1 is not None
        self.assertNotIn("replayed", r1)

        # Identical replay returns same run_id with replayed=True and creates no duplicate
        _, r2, _, _ = self._run_mao(
            "run", "create", "--name", "Idem Run", "--objective", "Test", "--request-id", "req-run-1"
        )
        assert r2 is not None
        self.assertTrue(r2.get("replayed"))
        self.assertEqual(r2["run_id"], r1["run_id"])

        _, runs, _, _ = self._run_mao("run", "list")
        assert runs is not None
        self.assertEqual(len(runs["runs"]), 1)

        # Different payload with same request_id fails with ConflictError (exit 5)
        rc, err, _, _ = self._run_mao(
            "run", "create", "--name", "Different", "--request-id", "req-run-1", expect_ok=False
        )
        self.assertEqual(rc, 5)
        assert err is not None
        self.assertEqual(err["error"]["code"], "conflict")

        # mao request show & list inspect stored receipts
        _, req_show, _, _ = self._run_mao("request", "show", "req-run-1")
        assert req_show is not None
        self.assertEqual(req_show["state"], "completed")
        self.assertEqual(req_show["method"], "run.create")

        _, req_list, _, _ = self._run_mao("request", "list", "--limit", "5")
        assert req_list is not None
        self.assertEqual([r["request_id"] for r in req_list["requests"]], ["req-run-1"])

    def test_cli_ask_resume_reply_file_inputs_check_limit_and_env_fallbacks(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "CLI Ergonomics")
        assert run is not None
        run_id = run["run_id"]
        task_dir = self.tasks_dir / "erg"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Ergonomics\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "erg", "--brief", str(brief)
        )
        assert task is not None
        _, disp, _, _ = self._run_mao("dispatch", "create", "--task", task["task_id"])
        assert disp is not None
        disp_id = disp["dispatch_id"]

        worker_env = {
            "MAO_RUN_ID": run_id,
            "MAO_TASK_ID": task["task_id"],
            "MAO_DISPATCH_ID": disp_id,
        }

        # Worker calls `dispatch note` and `msg ask` using ONLY MAO_* env fallbacks + file inputs
        note_file = task_dir / "note.txt"
        note_file.write_text("Working on step 1\n", encoding="utf-8")
        _, note_res, _, _ = self._run_mao(
            "dispatch", "note", "--note-file", str(note_file), extra_env=worker_env
        )
        assert note_res is not None
        self.assertEqual(note_res["progress_note"], "Working on step 1")

        q_file = task_dir / "question.txt"
        q_file.write_text("Pick format: JSON or YAML?", encoding="utf-8")
        _, ask_res, _, _ = self._run_mao(
            "msg", "ask", "--question-file", str(q_file), "--options", "json,yaml", extra_env=worker_env
        )
        assert ask_res is not None
        qid = ask_res["question"]["question_id"]
        self.assertEqual(ask_res["question"]["status"], "pending")

        # Resuming before reply times out cleanly without creating a second question
        _, res_to, _, _ = self._run_mao("msg", "ask", "--resume", qid, "--timeout", "0.1")
        assert res_to is not None
        self.assertTrue(res_to["timed_out"])
        self.assertIsNone(res_to["answer"])

        # Coordinator replies via --body-file
        reply_file = task_dir / "reply.txt"
        reply_file.write_text("Use JSON.\n", encoding="utf-8")
        _, rep_res, _, _ = self._run_mao("msg", "reply", qid, "--body-file", str(reply_file))
        assert rep_res is not None
        self.assertEqual(rep_res["question"]["status"], "answered")

        # Worker resumes -> gets answer immediately
        _, res_ok, _, _ = self._run_mao("msg", "ask", "--resume", qid, "--timeout", "1")
        assert res_ok is not None
        self.assertFalse(res_ok["timed_out"])
        self.assertEqual(res_ok["answer"], "Use JSON.")

        # Test check --limit pagination + --body-file on msg send
        body_file = task_dir / "body.txt"
        body_file.write_text("Multiline\nbody content\n", encoding="utf-8")
        for i in range(3):
            self._run_mao(
                "msg", "send", "--kind", "info", "--subject", f"Note {i}",
                "--body-file", str(body_file), extra_env=worker_env,
            )
        _, page1, _, _ = self._run_mao("check", "--run", run_id, "--limit", "2", "--auto-ack")
        assert page1 is not None
        self.assertEqual(len(page1["messages"]), 2)
        self.assertTrue(page1["has_more"])
        _, page2, _, _ = self._run_mao("check", "--run", run_id, "--limit", "2", "--auto-ack")
        assert page2 is not None
        self.assertEqual(len(page2["messages"]), 1)
        self.assertFalse(page2["has_more"])

        # Mutual exclusion guard: --body and --body-file together rejected (exit 2)
        rc_both, _, _, _ = self._run_mao(
            "msg", "send", "--kind", "info", "--body", "a", "--body-file", str(body_file),
            extra_env=worker_env, expect_ok=False,
        )
        self.assertEqual(rc_both, 2)

        # Worker records receipt via --summary-file and $MAO_DISPATCH_ID fallback
        summary_file = task_dir / "summary.txt"
        summary_file.write_text("Finished all work cleanly.\n", encoding="utf-8")
        _, rcpt_res, _, _ = self._run_mao(
            "receipt", "record", "--outcome", "succeeded", "--summary-file", str(summary_file),
            extra_env=worker_env,
        )
        assert rcpt_res is not None
        self.assertEqual(rcpt_res["receipt"]["dispatch_id"], disp_id)
        self.assertEqual(rcpt_res["receipt"]["summary"], "Finished all work cleanly.")

        # Complete run cleanly via CLI
        _, comp_run, _, _ = self._run_mao("run", "complete", run_id)
        assert comp_run is not None
        self.assertEqual(comp_run["status"], "completed")

    def test_e2e_circuit_breaker_reopen_and_worker_start_idempotency_and_cursor_read(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "E2E Breaker")
        assert run is not None
        run_id = run["run_id"]
        task_dir = self.tasks_dir / "cb"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Breaker task\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "cb", "--brief", str(brief),
            "--task-dir", str(task_dir),
        )
        assert task is not None
        task_id = task["task_id"]

        bad_script = self.tmp_dir / "no_rcpt.sh"
        bad_script.write_text("#!/bin/sh\necho 'attempt-line-1'\necho 'attempt-line-2'\nexit 0\n", encoding="utf-8")
        bad_script.chmod(bad_script.stat().st_mode | stat.S_IXUSR)

        # 3 consecutive unverified exits along a retry chain -> 3rd trips circuit_broken
        last_disp_id = None
        for attempt_idx in range(3):
            extra = ["--retry-of", last_disp_id] if last_disp_id else []
            _, st, _, _ = self._run_mao(
                "worker", "start", "--task", task_id, "--agent", "generic",
                "--timeout", "10", "--wait", *extra, "--", "/bin/sh", str(bad_script),
            )
            assert st is not None
            last_disp_id = st["dispatch"]["dispatch_id"]
            expected_status = "circuit_broken" if attempt_idx == 2 else "unverified"
            self.assertEqual(st["dispatch"]["status"], expected_status)
            self.assertEqual(st["dispatch"]["failure_count"], attempt_idx + 1)

        # 4th worker start is blocked by circuit breaker (exit code 6 = blocked)
        rc_blk, err_blk, _, _ = self._run_mao(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--", "/bin/sh", str(bad_script), expect_ok=False,
        )
        self.assertEqual(rc_blk, 6)
        assert err_blk is not None
        self.assertEqual(err_blk["error"]["code"], "blocked")

        # Reopen task explicitly -> fresh start succeeds and --request-id replays idempotently
        _, reopened, _, _ = self._run_mao("task", "reopen", task_id, "--notes", "Fixed script")
        assert reopened is not None
        self.assertEqual(reopened["status"], "ready")

        ok_script = self.tmp_dir / "ok.sh"
        ok_script.write_text(
            "#!/bin/sh\n"
            "echo 'hello-cursor-1'\n"
            "echo 'hello-cursor-2'\n"
            "printf '{\"dispatch_id\":\"%s\",\"outcome\":\"succeeded\",\"summary\":\"Recovered\",\"files_changed\":[],\"remaining_work\":\"\"}\\n' \"$MAO_DISPATCH_ID\" > \"$MAO_RECEIPT_FILE\"\n",
            encoding="utf-8",
        )
        ok_script.chmod(ok_script.stat().st_mode | stat.S_IXUSR)

        _, w_first, _, _ = self._run_mao(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--timeout", "10", "--wait", "--request-id", "req-wrk-ok",
            "--", "/bin/sh", str(ok_script),
        )
        assert w_first is not None
        self.assertEqual(w_first["dispatch"]["status"], "completed")
        self.assertEqual(w_first["dispatch"]["failure_count"], 0)
        wid = w_first["worker"]["worker_id"]

        # Replay identical worker start with same --request-id -> no duplicate worker launched!
        _, w_replay, _, _ = self._run_mao(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--timeout", "10", "--wait", "--request-id", "req-wrk-ok",
            "--", "/bin/sh", str(ok_script),
        )
        assert w_replay is not None
        self.assertTrue(w_replay.get("replayed"))
        self.assertEqual(w_replay["worker"]["worker_id"], wid)

        # CLI worker list includes liveness & next_action
        _, w_list, _, _ = self._run_mao("worker", "list", "--run", run_id)
        assert w_list is not None
        self.assertEqual(len(w_list["workers"]), 4)
        for item in w_list["workers"]:
            self.assertEqual(item["liveness"], "exited")
            self.assertEqual(item["next_action"], ["mao", "worker", "release", item["worker_id"]])

        # CLI cursor-based worker read
        _, r_p1, _, _ = self._run_mao("worker", "read", wid, "--cursor", "0", "--max-bytes", "10")
        assert r_p1 is not None
        self.assertTrue(r_p1["truncated"])
        self.assertEqual(r_p1["next_cursor"], 10)
        _, r_p2, _, _ = self._run_mao("worker", "read", wid, "--cursor", "10", "--max-bytes", "1024")
        assert r_p2 is not None
        self.assertFalse(r_p2["truncated"])
        self.assertIn("hello-cursor-1", r_p1["log_tail"] + r_p2["log_tail"])
        self.assertIn("hello-cursor-2", r_p1["log_tail"] + r_p2["log_tail"])

    def test_e2e_worker_abandon_cli_survives_supervisor_timeout_and_blocks_release_until_exit(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "E2E Abandon")
        assert run is not None
        task_dir = self.tasks_dir / "ab-cli"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Abandon CLI\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run["run_id"], "--slug", "ab-cli",
            "--brief", str(brief), "--task-dir", str(task_dir),
        )
        assert task is not None

        # Start a detached sleeper with a short 2s hard timeout
        _, started, _, _ = self._run_mao(
            "worker", "start", "--task", task["task_id"], "--agent", "generic",
            "--timeout", "2", "--", sys.executable, "-c", "import time; time.sleep(20)",
        )
        assert started is not None
        wid = started["worker"]["worker_id"]
        pid = started["worker"]["pid"]
        pgid = started["worker"]["pgid"]
        self.assertIsNotNone(pid)

        try:
            # Abandon via CLI before the 2s timeout fires
            _, ab, _, _ = self._run_mao(
                "worker", "abandon", wid, "--reason", "Keep running for manual inspection"
            )
            assert ab is not None
            self.assertEqual(ab["worker"]["status"], "abandoned")
            self.assertFalse(ab["already_settled"])

            # Wait past the 2s supervisor timeout: supervisor must detach WITHOUT killing the child!
            time.sleep(2.4)
            self.assertTrue(
                is_pid_alive(pid),
                "Supervisor must detach without terminating an abandoned worker when timeout elapses",
            )

            # Release must refuse while process is still alive (exit 5 = conflict)
            rc_rel, err_rel, _, _ = self._run_mao("worker", "release", wid, expect_ok=False)
            self.assertEqual(rc_rel, 5)
            assert err_rel is not None
            self.assertEqual(err_rel["error"]["code"], "conflict")

            # Status reports liveness=live and next_action=None
            _, st_live, _, _ = self._run_mao("worker", "status", wid)
            assert st_live is not None
            self.assertEqual(st_live["liveness"], "live")
            self.assertIsNone(st_live["next_action"])
        finally:
            if is_pid_alive(pid):
                terminate_process_group(pid, pgid, grace_sec=1.0)

        # Once exited, status recommends release and release succeeds
        _, st_dead, _, _ = self._run_mao("worker", "status", wid)
        assert st_dead is not None
        self.assertEqual(st_dead["liveness"], "exited")
        self.assertEqual(st_dead["next_action"], ["mao", "worker", "release", wid])
        _, rel_ok, _, _ = self._run_mao("worker", "release", wid)
        assert rel_ok is not None
        self.assertEqual(rel_ok["status"], "released")

    def test_worker_start_wait_request_id_survives_sigint_and_replays_without_duplicate(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Wait CtrlC Run")
        assert run is not None
        run_id = run["run_id"]
        task_dir = self.tasks_dir / "wait-ctrlc"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Wait Ctrl-C\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "wait-ctrlc",
            "--brief", str(brief), "--task-dir", str(task_dir),
        )
        assert task is not None

        slow_ok = self.tmp_dir / "slow_ok.sh"
        slow_ok.write_text(
            "#!/bin/sh\n"
            "sleep 2.0\n"
            "printf '{\"dispatch_id\":\"%s\",\"outcome\":\"succeeded\",\"summary\":\"Finished after SIGINT\",\"files_changed\":[],\"remaining_work\":\"\"}\\n' \"$MAO_DISPATCH_ID\" > \"$MAO_RECEIPT_FILE\"\n",
            encoding="utf-8",
        )
        slow_ok.chmod(slow_ok.stat().st_mode | stat.S_IXUSR)

        env = os.environ.copy()
        for k in list(env):
            if k.startswith("MAO_"):
                del env[k]
        env["PYTHONPATH"] = str(REPO_ROOT)
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "mao", "--json", "--state-dir", str(self.state_dir),
                "worker", "start", "--task", task["task_id"], "--agent", "generic",
                "--timeout", "10", "--wait", "--request-id", "req-wait-sigint",
                "--", "/bin/sh", str(slow_ok),
            ],
            cwd=str(self.tmp_dir),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            store = MaoStore(self.state_dir)
            deadline = time.monotonic() + 5.0
            launched_wid = None
            req_during = None
            while time.monotonic() < deadline:
                ws = store.list_workers(run_id=run_id)
                if ws and ws[0]["status"] == "running":
                    launched_wid = ws[0]["worker_id"]
                    try:
                        req_during = store.get_mutation_receipt("req-wait-sigint")
                    except Exception:
                        req_during = None
                    if req_during is not None and req_during["state"] == "completed":
                        break
                time.sleep(0.05)
            self.assertIsNotNone(launched_wid)
            assert req_during is not None

            # Receipt MUST already be 'completed' while worker is still running (BEFORE --wait returns)!
            self.assertEqual(req_during["state"], "completed")
            self.assertEqual(store.get_worker(launched_wid)["status"], "running")

            # Interrupt the waiting CLI process with SIGINT
            proc.send_signal(signal.SIGINT)
            proc.communicate(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)

        # Replaying the exact same --wait --request-id attaches and returns the completed worker
        _, replayed, _, _ = self._run_mao(
            "worker", "start", "--task", task["task_id"], "--agent", "generic",
            "--timeout", "10", "--wait", "--request-id", "req-wait-sigint",
            "--", "/bin/sh", str(slow_ok),
        )
        assert replayed is not None
        self.assertTrue(replayed.get("replayed"))
        self.assertEqual(replayed["worker"]["worker_id"], launched_wid)
        self.assertEqual(replayed["dispatch"]["status"], "completed")
        self.assertEqual(len(MaoStore(self.state_dir).list_workers(run_id=run_id)), 1)

    def test_cli_env_isolation_strict_receipt_ingest_wait_validation_and_human_outputs(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Isolation And Human")
        assert run is not None
        run_id = run["run_id"]
        task_dir = self.tasks_dir / "iso"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Iso\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "iso",
            "--brief", str(brief), "--task-dir", str(task_dir),
        )
        assert task is not None
        _, disp, _, _ = self._run_mao("dispatch", "create", "--task", task["task_id"])
        assert disp is not None

        # 1. Outer MAO_* env vars for a DIFFERENT run must NOT leak into explicit --run calls
        foreign_env = {
            "MAO_RUN_ID": "run-foreign-outer",
            "MAO_TASK_ID": "task-foreign-outer",
            "MAO_DISPATCH_ID": "disp-foreign-outer",
        }
        _, ask_iso, _, _ = self._run_mao(
            "msg", "ask", "--run", run_id, "--question", "Clean ask?", extra_env=foreign_env
        )
        assert ask_iso is not None
        self.assertIsNone(ask_iso["question"]["dispatch_id"])
        self.assertIsNone(ask_iso["question"]["task_id"])
        self.assertEqual(ask_iso["question"]["asker"], "worker")

        _, send_iso, _, _ = self._run_mao(
            "msg", "send", "--run", run_id, "--kind", "info", "--body", "Clean send",
            extra_env=foreign_env,
        )
        assert send_iso is not None
        self.assertEqual(send_iso["sender"], "coordinator")

        # 2. receipt ingest strictly rejects malformed non-string field types (exit 2)
        for bad_payload in (
            {"dispatch_id": disp["dispatch_id"], "outcome": "succeeded", "summary": ["not-str"]},
            {"dispatch_id": disp["dispatch_id"], "outcome": "succeeded", "summary": "ok", "files_changed": [123]},
            {"dispatch_id": disp["dispatch_id"], "outcome": "succeeded", "summary": "ok", "remaining_work": {"a": 1}},
        ):
            bad_file = self.tmp_dir / "bad_ingest.json"
            bad_file.write_text(json.dumps(bad_payload), encoding="utf-8")
            rc_ing, err_ing, _, _ = self._run_mao(
                "receipt", "ingest", "--dispatch", disp["dispatch_id"], "--file", str(bad_file),
                expect_ok=False,
            )
            self.assertEqual(rc_ing, 2)
            assert err_ing is not None
            self.assertEqual(err_ing["error"]["code"], "validation_error")

        # 3. Negative --timeout and non-positive --poll-interval rejected on check & msg ask
        for bad_cmd in (
            ("check", "--run", run_id, "--wait", "--timeout", "-1"),
            ("check", "--run", run_id, "--wait", "--poll-interval", "0"),
            ("msg", "ask", "--run", run_id, "--question", "Q?", "--wait", "--timeout", "-2"),
            ("msg", "ask", "--run", run_id, "--question", "Q?", "--wait", "--poll-interval", "-0.5"),
        ):
            rc_bad, err_bad, _, _ = self._run_mao(*bad_cmd, expect_ok=False)
            self.assertEqual(rc_bad, 2, f"Expected exit 2 for {bad_cmd}")
            assert err_bad is not None
            self.assertEqual(err_bad["error"]["code"], "validation_error")

        # 4. Non-JSON human-readable CLI output verified across all new subcommands
        def _run_human(*args: str) -> str:
            env = os.environ.copy()
            for k in list(env):
                if k.startswith("MAO_"):
                    del env[k]
            env["PYTHONPATH"] = str(REPO_ROOT)
            proc = subprocess.run(
                [sys.executable, "-m", "mao", "--state-dir", str(self.state_dir), *args],
                cwd=str(self.tmp_dir),
                env=env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(proc.returncode, 0, f"Human CLI failed for {args}: {proc.stderr}")
            return proc.stdout

        store = MaoStore(self.state_dir)
        wrk = store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(task_dir / "human.log"),
            status="running",
        )
        (task_dir / "human.log").write_text("hello human\n", encoding="utf-8")

        self.assertIn("Recorded progress note", _run_human("task", "note", task["task_id"], "--note", "step A"))
        self.assertIn("Recorded progress note", _run_human("dispatch", "note", disp["dispatch_id"], "--note", "step B"))
        self.assertIn("Progress Note: step B", _run_human("task", "show", task["task_id"]))
        self.assertIn("Progress Note: step B", _run_human("dispatch", "show", disp["dispatch_id"]))
        self.assertIn("Replied to", _run_human("msg", "reply", ask_iso["question"]["question_id"], "--body", "Human reply"))
        self.assertIn("answered", _run_human("msg", "questions", "--run", run_id))
        self.assertIn("Warning:", _run_human("worker", "abandon", wrk["worker_id"], "--reason", "debug"))
        self.assertIn("liveness=", _run_human("worker", "status", wrk["worker_id"]))
        self.assertIn("LIVENESS", _run_human("worker", "list", "--run", run_id))
        self.assertIn("cursor=0..", _run_human("worker", "read", wrk["worker_id"], "--cursor", "0", "--max-bytes", "64"))
        self.assertIn("Reopened task", _run_human("task", "reopen", task["task_id"], "--notes", "again"))
        self.assertIn("Created run", _run_human("run", "create", "--name", "Req Human", "--request-id", "req-hum-1"))
        self.assertIn("Replayed run", _run_human("run", "create", "--name", "Req Human", "--request-id", "req-hum-1"))
        self.assertIn("Request req-hum-1", _run_human("request", "show", "req-hum-1"))
        self.assertIn("req-hum-1", _run_human("request", "list"))
        self.assertIn("Stopped run", _run_human("run", "stop", run_id))
        self.assertIn("Resumed run", _run_human("run", "resume", run_id))
        self.assertIn("Completed run", _run_human("run", "complete", run_id, "--force"))

    def test_cli_task_reopen_downstream_guard_and_cascade(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Reopen Cascade CLI")
        assert run is not None
        run_id = run["run_id"]
        for slug in ("up", "down"):
            tdir = self.tasks_dir / slug
            tdir.mkdir(parents=True, exist_ok=True)
            (tdir / "TASK.md").write_text(f"# {slug}\n", encoding="utf-8")

        _, t_up, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "up",
            "--brief", str(self.tasks_dir / "up" / "TASK.md"), "--id", "CLI-UP",
        )
        _, t_down, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "down",
            "--brief", str(self.tasks_dir / "down" / "TASK.md"),
            "--depends-on", "CLI-UP", "--id", "CLI-DOWN",
        )
        assert t_up is not None and t_down is not None

        _, d_up, _, _ = self._run_mao("dispatch", "create", "--task", "CLI-UP")
        assert d_up is not None
        self._run_mao("receipt", "record", "--dispatch", d_up["dispatch_id"], "--outcome", "succeeded", "--summary", "Up ok")

        _, d_down, _, _ = self._run_mao("dispatch", "create", "--task", "CLI-DOWN")
        assert d_down is not None
        # Dispatched downstream blocks reopen (exit 5 = conflict)
        rc_act, err_act, _, _ = self._run_mao("task", "reopen", "CLI-UP", "--cascade", expect_ok=False)
        self.assertEqual(rc_act, 5)
        assert err_act is not None
        self.assertEqual(err_act["error"]["code"], "conflict")

        # Complete downstream -> plain reopen rejected (exit 5), --cascade succeeds and resets downstream
        self._run_mao("receipt", "record", "--dispatch", d_down["dispatch_id"], "--outcome", "succeeded", "--summary", "Down ok")
        rc_comp, err_comp, _, _ = self._run_mao("task", "reopen", "CLI-UP", expect_ok=False)
        self.assertEqual(rc_comp, 5)
        assert err_comp is not None
        self.assertEqual(err_comp["error"]["code"], "conflict")

        _, reopened, _, _ = self._run_mao("task", "reopen", "CLI-UP", "--cascade", "--notes", "Redo chain")
        assert reopened is not None
        self.assertEqual(reopened["status"], "ready")
        _, down_after, _, _ = self._run_mao("task", "show", "CLI-DOWN")
        assert down_after is not None
        self.assertEqual(down_after["status"], "pending")
        self.assertIsNone(down_after["current_dispatch_id"])

    def test_cli_remote_worker_stop_warning_and_release_force(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Remote Release CLI")
        assert run is not None
        run_id = run["run_id"]
        tdir = self.tasks_dir / "rem-cli"
        tdir.mkdir(parents=True, exist_ok=True)
        brief = tdir / "TASK.md"
        brief.write_text("# Remote CLI\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "rem-cli",
            "--brief", str(brief), "--task-dir", str(tdir),
        )
        assert task is not None

        dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
        dead_proc.wait(timeout=5)
        store = MaoStore(self.state_dir)
        disp = store.create_dispatch(task["task_id"])
        wrk = store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            host="macbook",
            workdir="/remote/work",
            command=["ssh", "macbook", "true"],
            log_file=str(tdir / "rem.log"),
            pid=dead_proc.pid,
            pgid=dead_proc.pid,
            status="running",
        )

        # CLI worker stop warns about local-only SSH stop
        _, stopped, _, _ = self._run_mao("worker", "stop", wrk["worker_id"], "--reason", "Stop remote")
        assert stopped is not None
        self.assertEqual(stopped["status"], "stopped")
        self.assertTrue(stopped.get("local_only"))
        self.assertIn("local SSH", stopped.get("warning", ""))

        # CLI worker status shows unverifiable liveness and no release recommendation
        _, st, _, _ = self._run_mao("worker", "status", wrk["worker_id"])
        assert st is not None
        self.assertEqual(st["liveness"], "unverifiable")
        self.assertIsNone(st["next_action"])

        # CLI worker release without --force fails with exit 5 (conflict)
        rc_no_force, err_no_force, _, _ = self._run_mao(
            "worker", "release", wrk["worker_id"], expect_ok=False
        )
        self.assertEqual(rc_no_force, 5)
        assert err_no_force is not None
        self.assertEqual(err_no_force["error"]["code"], "conflict")

        # CLI worker release --force succeeds
        _, forced, _, _ = self._run_mao("worker", "release", wrk["worker_id"], "--force")
        assert forced is not None
        self.assertEqual(forced["status"], "released")

        # --force MUST still refuse releasing a live/active local worker
        t2dir = self.tasks_dir / "live-local"
        t2dir.mkdir(parents=True, exist_ok=True)
        b2 = t2dir / "TASK.md"
        b2.write_text("# Live local\n", encoding="utf-8")
        _, t2, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "live-local",
            "--brief", str(b2), "--task-dir", str(t2dir),
        )
        assert t2 is not None
        d2 = store.create_dispatch(t2["task_id"])
        w2 = store.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            host="local",
            workdir=str(t2dir),
            command=["/bin/true"],
            log_file=str(t2dir / "live.log"),
            pid=os.getpid(),
            pgid=os.getpgrp(),
            status="running",
        )
        rc_live, err_live, _, _ = self._run_mao(
            "worker", "release", w2["worker_id"], "--force", expect_ok=False
        )
        self.assertEqual(rc_live, 5)
        assert err_live is not None
        self.assertEqual(err_live["error"]["code"], "conflict")

    def test_cli_remote_third_attempt_receipt_ingest_succeeded_and_failed(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Remote Ingest CLI")
        assert run is not None
        run_id = run["run_id"]
        store = MaoStore(self.state_dir)

        for slug, outcome, expected_status, expected_fc in (
            ("rem-ing-ok", "succeeded", "completed", 0),
            ("rem-ing-fail", "failed", "failed", 2),
        ):
            with self.subTest(slug=slug, outcome=outcome):
                tdir = self.tasks_dir / slug
                tdir.mkdir(parents=True, exist_ok=True)
                brief = tdir / "TASK.md"
                brief.write_text(f"# {slug}\n", encoding="utf-8")
                _, task, _, _ = self._run_mao(
                    "task", "create", "--run", run_id, "--slug", slug,
                    "--brief", str(brief), "--task-dir", str(tdir),
                )
                assert task is not None
                prev = None
                for idx in range(1, 4):
                    d = store.create_dispatch(task["task_id"], retry_of=prev)
                    w = store.register_worker(
                        d["dispatch_id"],
                        adapter="generic",
                        host="macbook",
                        workdir="/remote/work",
                        command=["ssh", "macbook", "true"],
                        log_file=str(tdir / f"{idx}.log"),
                        status="running",
                    )
                    settle_exited_worker(
                        store,
                        worker_id=w["worker_id"],
                        exit_code=0,
                        termination_reason="normal_exit",
                        receipt_file=None,
                    )
                    prev = d["dispatch_id"]
                assert prev is not None

                # Retry via CLI is blocked (exit 6) while unverified at 3 failures
                rc_blk, err_blk, _, _ = self._run_mao(
                    "dispatch", "create", "--task", task["task_id"], expect_ok=False
                )
                self.assertEqual(rc_blk, 6)
                assert err_blk is not None
                self.assertEqual(err_blk["error"]["code"], "blocked")

                # Manual CLI `mao receipt ingest` succeeds!
                rcpt_file = tdir / f"{prev}.receipt.json"
                summary_text = f"Remote {outcome} summary for {slug}"
                rcpt_file.write_text(
                    json.dumps(
                        {
                            "dispatch_id": prev,
                            "outcome": outcome,
                            "summary": summary_text,
                            "files_changed": [],
                            "remaining_work": "",
                        }
                    ),
                    encoding="utf-8",
                )
                _, ingested, _, _ = self._run_mao(
                    "receipt", "ingest", "--dispatch", prev, "--file", str(rcpt_file)
                )
                assert ingested is not None
                self.assertEqual(ingested["receipt"]["outcome"], outcome)

                _, disp_after, _, _ = self._run_mao("dispatch", "show", prev)
                assert disp_after is not None
                self.assertEqual(disp_after["status"], expected_status)
                self.assertEqual(disp_after["failure_count"], expected_fc)
                if outcome == "failed":
                    self.assertEqual(disp_after["last_failure"], summary_text)
                    # Retry via CLI now succeeds because explicit failed receipt did not trip breaker
                    _, d4, _, _ = self._run_mao("dispatch", "create", "--task", task["task_id"])
                    assert d4 is not None
                    self.assertEqual(d4["failure_count"], 2)
                else:
                    self.assertIsNone(disp_after["last_failure"])

    def test_f12_json_error_envelopes_for_argparse_io_and_sqlite_errors(self) -> None:
        env = os.environ.copy()
        for k in list(env):
            if k.startswith("MAO_"):
                env.pop(k, None)
        existing = env.get("PYTHONPATH", "")
        parts = [p for p in existing.split(os.pathsep) if p] if existing else []
        if str(REPO_ROOT) not in parts:
            parts.insert(0, str(REPO_ROOT))
        env["PYTHONPATH"] = os.pathsep.join(parts)

        # 1. Invalid enum choice with --json BEFORE subcommand
        rc, err, _, raw_err = self._run_mao(
            "worker", "start", "--task", "t-none", "--agent", "bogus-agent", expect_ok=False
        )
        self.assertEqual(rc, 2)
        assert err is not None, f"Expected valid JSON on stderr, got: {raw_err!r}"
        self.assertEqual(err["error"]["code"], "usage_error")
        self.assertIn("bogus-agent", err["error"]["message"])

        # 2. Invalid enum choice with --json AFTER subcommand
        after_proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "worker",
                "start",
                "--task",
                "t-none",
                "--agent",
                "bogus-agent",
                "--json",
            ],
            cwd=str(self.tmp_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(after_proc.returncode, 2)
        after_err = json.loads(after_proc.stderr)
        self.assertEqual(after_err["error"]["code"], "usage_error")

        # 3. Missing required option & unknown subcommand also emit JSON usage_error
        rc_req, err_req, _, _ = self._run_mao("task", "create", expect_ok=False)
        self.assertEqual(rc_req, 2)
        assert err_req is not None
        self.assertEqual(err_req["error"]["code"], "usage_error")

        rc_unk, err_unk, _, _ = self._run_mao("nonexistent-group", expect_ok=False)
        self.assertEqual(rc_unk, 2)
        assert err_unk is not None
        self.assertEqual(err_unk["error"]["code"], "usage_error")

        # 4. Non-JSON mode invalid enum still writes human usage + error text and exits 2
        plain_proc = subprocess.run(
            [sys.executable, "-m", "mao", "worker", "start", "--task", "t-none", "--agent", "bogus"],
            cwd=str(self.tmp_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(plain_proc.returncode, 2)
        self.assertIn("usage:", plain_proc.stderr)
        self.assertIn("mao: error:", plain_proc.stderr)

        # 5. Simulated OSError (<state>/specs replaced by a regular file -> FileExistsError)
        _, run, _, _ = self._run_mao("run", "create", "--name", "F12 Run")
        assert run is not None
        t_dir = self.tasks_dir / "f12-specs"
        t_dir.mkdir(parents=True, exist_ok=True)
        brief = t_dir / "TASK.md"
        brief.write_text("# F12 Brief\n", encoding="utf-8")
        _, task, _, _ = self._run_mao(
            "task",
            "create",
            "--run",
            run["run_id"],
            "--slug",
            "f12-specs",
            "--brief",
            str(brief),
            "--task-dir",
            str(t_dir),
        )
        assert task is not None
        specs_blocker = self.state_dir / "specs"
        if specs_blocker.is_dir():
            import shutil

            shutil.rmtree(specs_blocker)
        specs_blocker.write_text("not a directory", encoding="utf-8")

        rc_io, err_io, _, raw_io_err = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--",
            "/bin/true",
            expect_ok=False,
        )
        self.assertEqual(rc_io, 1)
        self.assertNotIn("Traceback", raw_io_err)
        assert err_io is not None, f"Expected JSON io_error on stderr, got: {raw_io_err!r}"
        self.assertEqual(err_io["error"]["code"], "io_error")
        self.assertEqual(err_io["error"]["details"]["exception"], "FileExistsError")

        # Passing --debug re-raises with traceback for troubleshooting
        debug_proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--json",
                "--debug",
                "--state-dir",
                str(self.state_dir),
                "worker",
                "start",
                "--task",
                task["task_id"],
                "--agent",
                "generic",
                "--",
                "/bin/true",
            ],
            cwd=str(self.tmp_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(debug_proc.returncode, 1)
        self.assertIn("Traceback", debug_proc.stderr)
        self.assertIn("FileExistsError", debug_proc.stderr)

        # 6. Simulated sqlite3.Error (corrupt state.db) emits database_error JSON with exit 1
        corrupt_state = self.tmp_dir / "corrupt-state"
        corrupt_state.mkdir(parents=True, exist_ok=True)
        (corrupt_state / "state.db").write_bytes(b"NOT A VALID SQLITE DATABASE FILE!!!")
        corrupt_proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--json",
                "--state-dir",
                str(corrupt_state),
                "run",
                "list",
            ],
            cwd=str(self.tmp_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(corrupt_proc.returncode, 1)
        self.assertNotIn("Traceback", corrupt_proc.stderr)
        corrupt_err = json.loads(corrupt_proc.stderr)
        self.assertEqual(corrupt_err["error"]["code"], "database_error")


if __name__ == "__main__":
    unittest.main()
