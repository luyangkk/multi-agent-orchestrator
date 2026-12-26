"""Tests for Tier-1 correctness, SQLite migration, crash recovery, atomic transitions, and guards."""

from __future__ import annotations

import concurrent.futures
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from mao._supervisor import (
    is_pid_alive,
    terminate_process_group,
)
from mao.db import MaoStore
from mao.errors import ConflictError, SafetyError, ValidationError
from mao.models import SCHEMA_VERSION, _is_proc_stat_dead, utc_now_iso
from mao.worker import WorkerManager
from tests.dispatch_fixtures import (
    claim_receipt, finish_report, freeze_report, generic_launch_kwargs, new_dispatch,
)


REPO_ROOT = Path(__file__).resolve().parent.parent


_LEGACY_V0_STATEMENTS = (
    """
    CREATE TABLE runs (
        run_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        objective TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL CHECK(status IN ('active','stopped','completed')),
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE tasks (
        task_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        slug TEXT NOT NULL,
        title TEXT NOT NULL,
        brief_path TEXT NOT NULL,
        task_dir TEXT NOT NULL,
        result_file TEXT,
        status TEXT NOT NULL CHECK(status IN ('pending','ready','dispatched','running','completed','failed','blocked')),
        pre_block_status TEXT,
        current_dispatch_id TEXT,
        verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')),
        verification_notes TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        UNIQUE(run_id, slug)
    )
    """,
    """
    CREATE TABLE task_dependencies (
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        depends_on_task_id TEXT NOT NULL REFERENCES tasks(task_id),
        PRIMARY KEY (task_id, depends_on_task_id)
    )
    """,
    """
    CREATE TABLE dispatches (
        dispatch_id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        attempt INTEGER NOT NULL,
        retry_of TEXT REFERENCES dispatches(dispatch_id),
        change_summary TEXT NOT NULL DEFAULT '',
        task_dir TEXT NOT NULL,
        brief_path TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('created','running','completed','failed','stopped','stalled','unverified')),
        created_at TEXT NOT NULL,
        started_at TEXT,
        ended_at TEXT
    )
    """,
    """
    CREATE TABLE workers (
        worker_id TEXT PRIMARY KEY,
        dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        adapter TEXT NOT NULL CHECK(adapter IN ('claude','agy','generic')),
        host TEXT NOT NULL DEFAULT 'local',
        workdir TEXT NOT NULL,
        model TEXT,
        effort TEXT,
        permission_mode TEXT,
        allowed_tools_json TEXT NOT NULL DEFAULT '[]',
        disallowed_tools_json TEXT NOT NULL DEFAULT '[]',
        skip_permissions INTEGER NOT NULL DEFAULT 0,
        timeout_sec INTEGER NOT NULL,
        stall_timeout_sec INTEGER NOT NULL,
        command_json TEXT NOT NULL,
        pid INTEGER,
        pgid INTEGER,
        log_file TEXT NOT NULL,
        result_file TEXT,
        status TEXT NOT NULL CHECK(status IN ('starting','running','exited','stopped','timed_out','stalled','released')),
        exit_code INTEGER,
        stalled_alerted INTEGER NOT NULL DEFAULT 0,
        last_heartbeat_at TEXT,
        last_log_size INTEGER NOT NULL DEFAULT 0,
        last_result_size INTEGER NOT NULL DEFAULT 0,
        started_at TEXT,
        ended_at TEXT,
        released_at TEXT
    )
    """,
    """
    CREATE TABLE messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT NOT NULL UNIQUE,
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        task_id TEXT REFERENCES tasks(task_id),
        dispatch_id TEXT REFERENCES dispatches(dispatch_id),
        recipient TEXT NOT NULL,
        sender TEXT NOT NULL,
        kind TEXT NOT NULL CHECK(kind IN ('worker_done','escalation','question','heartbeat','info')),
        subject TEXT NOT NULL DEFAULT '',
        body TEXT NOT NULL DEFAULT '',
        payload_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL,
        acked_at TEXT,
        acked_by TEXT
    )
    """,
    """
    CREATE TABLE gates (
        gate_id TEXT PRIMARY KEY,
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        category TEXT NOT NULL CHECK(category IN ('spending','sending','deleting','permissions','direction','other')),
        question TEXT NOT NULL,
        options_json TEXT NOT NULL DEFAULT '[]',
        status TEXT NOT NULL CHECK(status IN ('open','resolved')),
        resolution TEXT,
        resolved_by TEXT,
        resolution_notes TEXT,
        created_at TEXT NOT NULL,
        resolved_at TEXT
    )
    """,
    """
    CREATE TABLE receipts (
        receipt_id TEXT PRIMARY KEY,
        dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
        task_id TEXT NOT NULL REFERENCES tasks(task_id),
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        outcome TEXT NOT NULL CHECK(outcome IN ('succeeded','failed')),
        summary TEXT NOT NULL,
        files_changed_json TEXT NOT NULL DEFAULT '[]',
        remaining_work TEXT NOT NULL DEFAULT '',
        verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')),
        verification_notes TEXT,
        created_at TEXT NOT NULL,
        verified_at TEXT
    )
    """,
)


class TestCorrectnessAndRecovery(unittest.TestCase):
    """Verify schema migration, atomic transitions, crash recovery, run/gate guards, and SSH stat safety."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-correctness-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)
        self._spawned_procs: list[subprocess.Popen] = []
        self._orphan_pids: list[int] = []

    def tearDown(self) -> None:
        for proc in self._spawned_procs:
            if proc.poll() is None:
                terminate_process_group(proc.pid, os.getpgid(proc.pid), grace_sec=1.0, proc=proc)
        for pid in self._orphan_pids:
            if is_pid_alive(pid):
                terminate_process_group(pid, pid, grace_sec=1.0)
        for sup_proc in list(self.wm._spawned_supervisors.values()):
            if sup_proc.poll() is None:
                terminate_process_group(
                    sup_proc.pid, os.getpgid(sup_proc.pid), grace_sec=1.0, proc=sup_proc
                )
        self.wm._reap_finished_supervisors()
        self._tmp.cleanup()

    def _brief(self, slug: str) -> tuple[Path, Path]:
        task_dir = self.tmp_dir / "tasks" / slug
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text(f"# Brief {slug}\n", encoding="utf-8")
        return task_dir, brief

    def _reject_for_retry(self, dispatch):
        dispatch_id = dispatch["dispatch_id"]
        self.store.reject_dispatch(dispatch_id, reason="Fixture rollback")
        self.store.release_workspace(dispatch["workspace_id"], dispatch_id, dispatch["generation"])

    def _dead_pid(self) -> int:
        proc = subprocess.Popen([sys.executable, "-c", "pass"])
        proc.wait(timeout=5)
        return proc.pid

    # ------------------------------------------------------------------
    # 1. Legacy v0 -> v2 migration and DB file permission hardening
    # ------------------------------------------------------------------

    def test_v0_to_v2_migration_preserves_data_and_hardens_permissions(self) -> None:
        legacy_dir = self.tmp_dir / "legacy-state"
        legacy_dir.mkdir(parents=True, exist_ok=True)
        db_path = legacy_dir / "state.db"
        now = utc_now_iso()

        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = ON")
        for stmt in _LEGACY_V0_STATEMENTS:
            conn.execute(stmt)
        conn.execute(
            "INSERT INTO runs VALUES ('run-v0', 'Legacy', 'Goal', 'active', '{}', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-v0', 'run-v0', 'legacy', 'Legacy Task', "
            "'/tmp/TASK.md', '/tmp', NULL, 'completed', NULL, 'd-v0', 'verified', 'ok', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-v0', 't-v0', 'run-v0', 1, NULL, '', '/tmp', "
            "'/tmp/TASK.md', 'completed', ?, ?, ?)",
            (now, now, now),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-d-v0', 'd-v0', 't-v0', 'run-v0', 'generic', 'local', "
            "'/tmp', NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"echo\"]', 123, 123, "
            "'/tmp/d-v0.log', NULL, 'exited', 0, 0, ?, 10, 0, ?, ?, NULL)",
            (now, now, now),
        )
        conn.execute(
            "INSERT INTO messages (message_id, run_id, task_id, dispatch_id, recipient, sender, "
            "kind, subject, body, payload_json, created_at) VALUES "
            "('msg-000001', 'run-v0', 't-v0', 'd-v0', 'coordinator', 'wrk-d-v0', 'worker_done', "
            "'Done', 'Summary', '{}', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO receipts VALUES ('rcpt-d-v0', 'd-v0', 't-v0', 'run-v0', 'succeeded', "
            "'All done', '[]', '', 'verified', 'ok', ?, ?)",
            (now, now),
        )
        conn.commit()
        conn.close()

        # Open MaoStore on legacy DB -> migrates cleanly to SCHEMA_VERSION
        migrated = MaoStore(legacy_dir)

        check_conn = sqlite3.connect(str(db_path))
        self.assertEqual(check_conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(check_conn.execute("PRAGMA foreign_key_check").fetchall(), [])
        check_conn.close()

        # Existing rows intact
        self.assertEqual(migrated.get_run("run-v0")["name"], "Legacy")
        self.assertEqual(migrated.get_task("t-v0")["status"], "completed")
        disp = migrated.get_dispatch("d-v0")
        self.assertEqual(disp["failure_count"], 0)
        self.assertIsNone(disp["progress_note"])
        wrk = migrated.get_worker("wrk-d-v0")
        self.assertIsNone(wrk["supervisor_pid"])
        self.assertIsNone(wrk["termination_reason"])
        self.assertEqual(wrk["created_at"], now)
        self.assertEqual(migrated.get_receipt("d-v0")["summary"], "All done")
        msgs = migrated.list_messages(run_id="run-v0")
        self.assertEqual(len(msgs), 1)
        self.assertIsNone(msgs[0]["thread_id"])

        self.assertEqual(disp["protocol"], "one-v1")
        with self.assertRaisesRegex(ConflictError, "--state-dir"):
            migrated.create_dispatch("t-v0")
        with self.assertRaisesRegex(ConflictError, "--state-dir"):
            migrated.record_receipt("d-v0", "succeeded", "Late report")
        self.assertEqual(migrated.get_receipt("d-v0")["summary"], "All done")

        # POSIX 0o600 permission hardening
        if os.name != "nt":
            mode = stat.S_IMODE(db_path.stat().st_mode)
            self.assertEqual(mode, 0o600)

    # ------------------------------------------------------------------
    # 2. Terminal state immutability, atomic claims, and stop/heartbeat safety
    # ------------------------------------------------------------------

    def test_terminal_state_immutability_atomic_claims_and_idempotent_stop(self) -> None:
        run = self.store.create_run(name="Atomic Run", run_id="run-atomic")
        task_dir, brief = self._brief("atom")
        task = self.store.create_task(run["run_id"], "atom", str(brief), task_dir=str(task_dir))
        freeze_report(self.store, task["task_id"], read=True)
        disp = self.store.create_dispatch(task["task_id"])
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(task_dir / "atom.log"),
            status="starting",
        )

        # Stop while 'starting' prevents claim_worker_running from resurrecting it
        stopped = self.wm.stop_worker(wrk["worker_id"], reason="Cancelled early")
        self.assertEqual(stopped["status"], "stopped")
        self.assertEqual(stopped["termination_reason"], "stopped_by_coordinator")

        claimed_run, still_stopped = self.store.claim_worker_running(
            wrk["worker_id"], pid=99999, pgid=99999
        )
        self.assertFalse(claimed_run)
        self.assertEqual(still_stopped["status"], "stopped")

        with self.assertRaises(ConflictError):
            self.store.update_worker(wrk["worker_id"], status="running")
        with self.assertRaises(ConflictError):
            self.store.update_dispatch_status(disp["dispatch_id"], "running")

        # Late heartbeat after stop MUST NOT mutate worker last_heartbeat_at or status
        hb_before = self.store.get_worker(wrk["worker_id"])["last_heartbeat_at"]
        self.store.send_message(
            run["run_id"],
            "heartbeat",
            dispatch_id=disp["dispatch_id"],
            task_id=task["task_id"],
            subject="Late pulse",
        )
        w_after_hb = self.store.get_worker(wrk["worker_id"])
        self.assertEqual(w_after_hb["status"], "stopped")
        self.assertEqual(w_after_hb["last_heartbeat_at"], hb_before)

        self._reject_for_retry(disp)
        # Second attempt: test atomic stall claim and stop_worker not clobbering 'exited'
        d2 = self.store.create_dispatch(task["task_id"], retry_of=disp["dispatch_id"])
        w2 = self.store.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(task_dir / "atom2.log"),
            status="running",
        )
        first_stall, w2_stalled = self.store.claim_worker_stall(w2["worker_id"])
        second_stall, _ = self.store.claim_worker_stall(w2["worker_id"])
        self.assertTrue(first_stall)
        self.assertFalse(second_stall)
        self.assertEqual(w2_stalled["status"], "stalled")

        # Settle w2 as exited -> calling stop_worker MUST preserve 'exited' and not emit stop info
        claimed_exit, w2_exited = self.store.claim_worker_terminal(
            w2["worker_id"], "exited", exit_code=0, termination_reason="normal_exit"
        )
        self.assertTrue(claimed_exit)
        self.assertEqual(w2_exited["status"], "exited")
        info_count_before = len(self.store.list_messages(run_id=run["run_id"], kinds=["info"]))
        stop_after_exit = self.wm.stop_worker(w2["worker_id"], reason="Late stop")
        self.assertEqual(stop_after_exit["status"], "exited")
        info_count_after = len(self.store.list_messages(run_id=run["run_id"], kinds=["info"]))
        self.assertEqual(info_count_before, info_count_after)

    # ------------------------------------------------------------------
    # 3. Crash recovery: stuck 'starting', dead supervisor + orphan timeout, Popen failure
    # ------------------------------------------------------------------

    def test_crash_recovery_stuck_starting_worker(self) -> None:
        run = self.store.create_run(name="Crash Starting", run_id="run-crash-start")
        task_dir, brief = self._brief("stuck-start")
        task = self.store.create_task(run["run_id"], "stuck-start", str(brief), task_dir=str(task_dir))
        freeze_report(self.store, task["task_id"], read=True)
        disp = self.store.create_dispatch(task["task_id"])
        dead_sup = self._dead_pid()
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["/bin/true"],
            log_file=str(task_dir / "stuck.log"),
            supervisor_pid=dead_sup,
            status="starting",
        )
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        stale_spec = specs_dir / f"{wrk['worker_id']}.json"
        stale_spec.write_text("{}", encoding="utf-8")

        res1 = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(res1["worker"]["status"], "exited")
        self.assertEqual(res1["worker"]["termination_reason"], "supervisor_crashed")
        self.assertFalse(stale_spec.exists())
        self.assertEqual(self.store.get_dispatch(disp["dispatch_id"])["status"], "unverified")
        self.assertIn(self.store.get_task(task["task_id"])["status"], ("running", "dispatched"))

        # Repeated refresh must not emit duplicate escalations
        self.wm.refresh_worker(wrk["worker_id"])
        escs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        self.assertEqual(len(escs), 1)
        self.assertIn("supervisor crashed", escs[0]["subject"].lower())

    def test_crash_recovery_orphaned_child_past_hard_timeout(self) -> None:
        run = self.store.create_run(name="Orphan Timeout", run_id="run-orphan-to")
        task_dir, brief = self._brief("orphan")
        task = self.store.create_task(run["run_id"], "orphan", str(brief), task_dir=str(task_dir))
        freeze_report(self.store, task["task_id"], read=True)
        disp = self.store.create_dispatch(task["task_id"])

        # Launch a genuine orphan: a short-lived parent spawns a detached sleeper in its own
        # session, prints the child PID, and exits (simulating a crashed supervisor).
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
        orphan_pid = int(spawner.stdout.strip())
        self._orphan_pids.append(orphan_pid)
        dead_sup = self._dead_pid()

        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(task_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(task_dir / "orphan.log"),
            timeout_sec=1,
            stall_timeout_sec=60,
            pid=orphan_pid,
            pgid=orphan_pid,
            supervisor_pid=dead_sup,
            status="running",
        )
        # Backdate started_at so it's unambiguously past timeout_sec=1
        self.store.update_worker(wrk["worker_id"], started_at="2020-01-01T00:00:00Z")

        res = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(res["worker"]["status"], "timed_out")
        self.assertEqual(res["worker"]["termination_reason"], "timeout")
        self.assertFalse(res["pid_alive"])
        self.assertFalse(is_pid_alive(orphan_pid))
        self.assertEqual(self.store.get_dispatch(disp["dispatch_id"])["status"], "unverified")
        self.assertIn(self.store.get_task(task["task_id"])["status"], ("running", "dispatched"))
        escs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        self.assertEqual(len(escs), 1)
        self.assertEqual(escs[0]["subject"], "Worker timed out")

    def test_start_worker_spawn_failure_leaves_no_orphan_starting_rows(self) -> None:
        run = self.store.create_run(name="Spawn Fail", run_id="run-spawn-fail")
        task_dir, brief = self._brief("spawn-fail")
        task = self.store.create_task(run["run_id"], "spawn-fail", str(brief), task_dir=str(task_dir))
        freeze_report(self.store, task["task_id"], read=True)

        with mock.patch("mao.worker.subprocess.Popen", side_effect=OSError("boom")):
            with self.assertRaises(OSError):
                self.wm.start_worker(
                    task["task_id"],
                    adapter="generic",
                    command_template=["/bin/true"],
                )

        workers = self.store.list_workers(run_id=run["run_id"])
        self.assertEqual(len(workers), 1)
        self.assertEqual(workers[0]["status"], "exited")
        self.assertEqual(workers[0]["termination_reason"], "spawn_failed")
        dispatches = self.store.list_dispatches(run_id=run["run_id"])
        self.assertEqual(dispatches[0]["status"], "unverified")
        self.assertIn(self.store.get_task(task["task_id"])["status"], ("running", "dispatched"))

    # ------------------------------------------------------------------
    # 4. Run lifecycle guards, completion/resume, and DAG convergence
    # ------------------------------------------------------------------

    def test_stopped_and_completed_run_guards_resume_and_convergence(self) -> None:
        run = self.store.create_run(name="Lifecycle Run", run_id="run-life")
        self.assertEqual(self.store.show_run(run["run_id"])["convergence"], "empty")

        t1_dir, t1_brief = self._brief("t1")
        t1 = self.store.create_task(run["run_id"], "t1", str(t1_brief), task_dir=str(t1_dir), task_id="T1")
        freeze_report(self.store, t1["task_id"], read=True)
        self.assertEqual(self.store.show_run(run["run_id"])["convergence"], "active")

        # Stop run -> creating task or dispatch MUST raise ConflictError
        self.store.stop_run(run["run_id"])
        t2_dir, t2_brief = self._brief("t2")
        with self.assertRaises(ConflictError):
            self.store.create_task(run["run_id"], "t2", str(t2_brief), task_dir=str(t2_dir))
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(t1["task_id"])

        # Resume run -> scheduling works again
        resumed = self.store.resume_run(run["run_id"])
        self.assertEqual(resumed["status"], "active")

        # Gate T1 -> convergence becomes 'stuck_blocked'
        gate = self.store.create_gate(t1["task_id"], "Proceed?", options=["go", "no"])
        self.assertEqual(self.store.show_run(run["run_id"])["convergence"], "stuck_blocked")
        # complete_run refuses while unfinished tasks exist (without force)
        with self.assertRaises(ConflictError):
            self.store.complete_run(run["run_id"])

        self.store.resolve_gate(gate["gate_id"], "go")
        d1 = self.store.create_dispatch(t1["task_id"])
        finish_report(self.store, d1)

        shown = self.store.show_run(run["run_id"])
        self.assertEqual(shown["convergence"], "all_done")
        self.assertTrue(shown["all_succeeded"])

        completed = self.store.complete_run(run["run_id"])
        self.assertEqual(completed["status"], "completed")
        with self.assertRaises(ConflictError):
            self.store.stop_run(run["run_id"])
        self.assertEqual(self.store.get_run(run["run_id"])["status"], "completed")
        with self.assertRaises(ConflictError):
            self.store.resume_run(run["run_id"])
        with self.assertRaises(ConflictError):
            self.store.create_task(run["run_id"], "t3", str(t2_brief), task_dir=str(t2_dir))

    # ------------------------------------------------------------------
    # 5. Gate & DAG consistency guards + SSH remote result_file stat guard
    # ------------------------------------------------------------------

    def test_add_dependency_guard_and_late_gate_resolution_guard(self) -> None:
        run = self.store.create_run(name="Guard Run", run_id="run-guard")
        d_a, b_a = self._brief("ga")
        d_b, b_b = self._brief("gb")
        self.store.create_task(run["run_id"], "ga", str(b_a), task_dir=str(d_a), task_id="GA")
        self.store.create_task(run["run_id"], "gb", str(b_b), task_dir=str(d_b), task_id="GB")

        finish_report(self.store, new_dispatch(self.store, "GA"))
        with self.assertRaises(ConflictError):
            self.store.add_dependency("GA", "GB")

        dispatch = new_dispatch(self.store, "GB")
        gate = self.store.create_gate("GB", "Check?", options=["ok", "no"])
        self.store.reject_dispatch(dispatch["dispatch_id"], reason="Attempt failed while gated")
        self.assertEqual(self.store.get_task("GB")["status"], "blocked")
        resolved = self.store.resolve_gate(gate["gate_id"], "ok")
        self.assertEqual(resolved["task_status"], "failed")


    def test_receipt_fences_stopped_workers_and_allows_unverified_normal_exit(self):
        run = self.store.create_run(name="Fence Run", run_id="run-fence")
        for status, reason in (("stopped", "stopped_by_coordinator"),
                               ("abandoned", "abandoned"), ("timed_out", "timeout"),
                               ("exited", "normal_exit")):
            with self.subTest(worker_status=status):
                directory, brief = self._brief(status)
                task = self.store.create_task(run["run_id"], status, str(brief))
                dispatch = new_dispatch(self.store, task["task_id"], read=True)
                key = dispatch["dispatch_id"]
                self.store.register_worker(
                    key, adapter="generic", workdir=str(directory), command=["fixture"],
                    log_file=str(directory / "worker.log"), status="running",
                )
                self.store.settle_worker_and_dispatch(key, status, exit_code=0, termination_reason=reason)
                if status == "exited":
                    claim_receipt(self.store, key)
                    self.assertEqual(self.store.get_receipt(key)["verification_status"], "unverified")
                else:
                    with self.assertRaises(ConflictError):
                        claim_receipt(self.store, key)
                self.assertEqual(self.store.get_dispatch(key)["status"], "unverified")

    def test_complete_run_rejects_open_gates_without_force_and_allows_with_force(self) -> None:
        run = self.store.create_run(name="Open Gate Complete", run_id="run-open-gate")
        t_dir, brief = self._brief("og")
        t = self.store.create_task(run["run_id"], "og", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, t["task_id"], read=True)
        disp = self.store.create_dispatch(t["task_id"])
        self.store.create_gate(t["task_id"], "Still unresolved?")
        self._reject_for_retry(disp)
        self.assertEqual(self.store.get_task(t["task_id"])["status"], "blocked")

        with self.assertRaises(ConflictError) as ctx:
            self.store.complete_run(run["run_id"], force=False)
        self.assertEqual(ctx.exception.details.get("unfinished_tasks"), 1)

        completed = self.store.complete_run(run["run_id"], force=True)
        self.assertEqual(completed["status"], "completed")

    def test_proc_stat_zombie_parser_and_same_process_supervisor_reap_and_heartbeat_guard(self) -> None:
        # Unit-test Linux /proc/<pid>/stat parsing (including spaces and nested parens in comm)
        self.assertTrue(_is_proc_stat_dead("1234 (python3) Z 1 1234 1234 0 -1"))
        self.assertTrue(_is_proc_stat_dead("1234 (worker (helper) 1) Z 1 1234 1234"))
        self.assertTrue(_is_proc_stat_dead("1234 (exiting) X 1 1234"))
        self.assertTrue(_is_proc_stat_dead("1234 (dead) x 1 1234"))
        self.assertFalse(_is_proc_stat_dead("1234 (python3 (live)) S 1 1234 1234"))
        self.assertFalse(_is_proc_stat_dead("1234 (running) R 1 1234"))
        self.assertFalse(_is_proc_stat_dead("malformed-stat-line"))

        # Same-process wait=False start + supervisor exit -> refresh_worker reaps supervisor Popen
        run = self.store.create_run(name="Reap Run", run_id="run-reap")
        t_dir, brief = self._brief("reap")
        t = self.store.create_task(run["run_id"], "reap", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, t["task_id"], read=True)
        started = self.wm.start_worker(
            t["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "pass"],
            timeout_sec=10,
            wait=False,
        )
        wid = started["worker"]["worker_id"]
        sup_pid = started["worker"]["supervisor_pid"]
        self.assertIsNotNone(sup_pid)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            st = self.wm.refresh_worker(wid)
            if st["worker"]["status"] == "exited" and not is_pid_alive(sup_pid):
                break
            time.sleep(0.05)
        self.assertFalse(is_pid_alive(sup_pid), "Supervisor process should be reaped, not zombie")

        # allowed_from guard prevents passive heartbeat updates from mutating settled workers
        with self.assertRaises(ConflictError):
            self.store.update_worker(wid, allowed_from=("running", "stalled"), last_log_size=999)

        # release_worker is idempotent and preserves original released_at
        self.store.reject_dispatch(started["dispatch"]["dispatch_id"], reason="Clean up reaping fixture")
        rel1 = self.wm.release_worker(wid)
        rel2 = self.wm.release_worker(wid)
        self.assertEqual(rel1["released_at"], rel2["released_at"])

    def test_concurrent_check_stop_abandon_reply_and_atomic_idempotent_create_stress(self) -> None:
        def _cli(*args: str) -> subprocess.CompletedProcess:
            env = os.environ.copy()
            for k in list(env):
                if k.startswith("MAO_"):
                    del env[k]
            existing = env.get("PYTHONPATH", "")
            parts = [p for p in existing.split(os.pathsep) if p] if existing else []
            if str(REPO_ROOT) not in parts:
                parts.insert(0, str(REPO_ROOT))
            env["PYTHONPATH"] = os.pathsep.join(parts)
            return subprocess.run(
                [sys.executable, "-m", "mao", "--json", "--state-dir", str(self.state_dir), *args],
                capture_output=True,
                text=True,
                env=env,
                timeout=15,
            )

        # 1. 8 concurrent identical run create --request-id calls: all succeed with same run_id
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            create_results = list(
                ex.map(
                    lambda _: _cli(
                        "run", "create", "--name", "Stress Atomic", "--request-id", "req-race-run"
                    ),
                    range(8),
                )
            )
        for res in create_results:
            self.assertEqual(res.returncode, 0, f"Concurrent idempotent create failed: {res.stderr}")
        run_ids = {json.loads(res.stdout)["run_id"] for res in create_results}
        self.assertEqual(len(run_ids), 1)
        run_id = next(iter(run_ids))
        self.assertEqual(len(self.store.list_runs()), 1)

        # 2. 10 concurrent mao check calls on a stalled worker: zero failures, exactly 1 escalation
        t_dir, brief = self._brief("stress-stall")
        task = self.store.create_task(run_id, "stress-stall", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, task["task_id"], read=True)
        started = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            timeout_sec=20,
            stall_timeout_sec=1,
            command_template=[sys.executable, "-c", "import time; time.sleep(15)"],
            wait=False,
        )
        wid = started["worker"]["worker_id"]
        pid = started["worker"]["pid"]
        if pid:
            self._orphan_pids.append(pid)
        time.sleep(1.3)

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            check_results = list(ex.map(lambda _: _cli("check", "--run", run_id), range(10)))
        for res in check_results:
            self.assertEqual(res.returncode, 0, f"Concurrent check failed: {res.stderr}")
        stall_escs = [
            m
            for m in self.store.list_messages(run_id=run_id, kinds=["escalation"])
            if "stalled" in m["subject"].lower()
        ]
        self.assertEqual(len(stall_escs), 1)

        # 3. 6 concurrent stop/abandon calls on the same worker: zero failures, single terminal status
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            race_results = list(
                ex.map(
                    lambda i: _cli("worker", "stop" if i % 2 == 0 else "abandon", wid),
                    range(6),
                )
            )
        for res in race_results:
            self.assertEqual(res.returncode, 0, f"Concurrent stop/abandon failed: {res.stderr}")
        final_w = self.store.get_worker(wid)
        self.assertIn(final_w["status"], ("stopped", "abandoned"))
        info_msgs = self.store.list_messages(run_id=run_id, kinds=["info"])
        self.assertEqual(len(info_msgs), 1)

        # 4. 8 concurrent identical msg reply calls: zero failures, exactly 1 non-duplicate winner
        q = self.store.ask_question(run_id, "Concurrent reply?")["question"]
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            rep_results = list(
                ex.map(
                    lambda _: _cli("msg", "reply", q["question_id"], "--body", "Same answer"),
                    range(8),
                )
            )
        for res in rep_results:
            self.assertEqual(res.returncode, 0, f"Concurrent reply failed: {res.stderr}")
        winners = [json.loads(r.stdout) for r in rep_results if not json.loads(r.stdout)["duplicate"]]
        self.assertEqual(len(winners), 1)

    # ------------------------------------------------------------------
    # 7. Batch 1 regressions: v2->v3 migration, F-02, F-03, F-04, A-01, A-03
    # ------------------------------------------------------------------

    def _spawn_detached_sleeper(self, seconds: int = 30) -> int:
        spawner = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import subprocess, sys; "
                    f"p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep({seconds})'], "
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
        pid = int(spawner.stdout.strip())
        self._orphan_pids.append(pid)
        return pid

    def test_v2_to_v3_migration_backfills_worker_created_at_and_enforces_active_index(self) -> None:
        v2_dir = self.tmp_dir / "v2-state"
        v2_dir.mkdir(parents=True, exist_ok=True)
        db_path = v2_dir / "state.db"
        now = "2026-01-15T12:00:00Z"

        # Construct a genuine schema v2 database (without workers.created_at or active unique index).
        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "CREATE TABLE runs (run_id TEXT PRIMARY KEY, name TEXT NOT NULL, objective TEXT NOT NULL DEFAULT '', "
            "status TEXT NOT NULL CHECK(status IN ('active','stopped','completed')), metadata_json TEXT NOT NULL DEFAULT '{}', "
            "created_at TEXT NOT NULL, updated_at TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE tasks (task_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), "
            "slug TEXT NOT NULL, title TEXT NOT NULL, brief_path TEXT NOT NULL, task_dir TEXT NOT NULL, "
            "result_file TEXT, status TEXT NOT NULL CHECK(status IN ('pending','ready','dispatched','running','completed','failed','blocked')), "
            "pre_block_status TEXT, current_dispatch_id TEXT, "
            "verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')), "
            "verification_notes TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, UNIQUE(run_id, slug))"
        )
        conn.execute(
            "CREATE TABLE task_dependencies (task_id TEXT NOT NULL REFERENCES tasks(task_id), "
            "depends_on_task_id TEXT NOT NULL REFERENCES tasks(task_id), PRIMARY KEY (task_id, depends_on_task_id))"
        )
        conn.execute(
            "CREATE TABLE dispatches (dispatch_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(task_id), "
            "run_id TEXT NOT NULL REFERENCES runs(run_id), attempt INTEGER NOT NULL, "
            "retry_of TEXT REFERENCES dispatches(dispatch_id), change_summary TEXT NOT NULL DEFAULT '', "
            "task_dir TEXT NOT NULL, brief_path TEXT NOT NULL, "
            "status TEXT NOT NULL CHECK(status IN ('created','running','completed','failed','stopped','stalled','unverified','circuit_broken')), "
            "failure_count INTEGER NOT NULL DEFAULT 0, last_failure TEXT, progress_note TEXT, progress_updated_at TEXT, "
            "created_at TEXT NOT NULL, started_at TEXT, ended_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE workers (worker_id TEXT PRIMARY KEY, dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id), "
            "task_id TEXT NOT NULL REFERENCES tasks(task_id), run_id TEXT NOT NULL REFERENCES runs(run_id), "
            "adapter TEXT NOT NULL CHECK(adapter IN ('claude','agy','generic')), host TEXT NOT NULL DEFAULT 'local', "
            "workdir TEXT NOT NULL, model TEXT, effort TEXT, permission_mode TEXT, "
            "allowed_tools_json TEXT NOT NULL DEFAULT '[]', disallowed_tools_json TEXT NOT NULL DEFAULT '[]', "
            "skip_permissions INTEGER NOT NULL DEFAULT 0, timeout_sec INTEGER NOT NULL, stall_timeout_sec INTEGER NOT NULL, "
            "command_json TEXT NOT NULL, prompt_prefix TEXT, pid INTEGER, pgid INTEGER, supervisor_pid INTEGER, "
            "log_file TEXT NOT NULL, result_file TEXT, "
            "status TEXT NOT NULL CHECK(status IN ('starting','running','exited','stopped','timed_out','stalled','released','abandoned')), "
            "exit_code INTEGER, termination_reason TEXT, stalled_alerted INTEGER NOT NULL DEFAULT 0, "
            "last_heartbeat_at TEXT, last_log_size INTEGER NOT NULL DEFAULT 0, last_result_size INTEGER NOT NULL DEFAULT 0, "
            "started_at TEXT, ended_at TEXT, released_at TEXT)"
        )
        conn.execute(
            "INSERT INTO runs VALUES ('run-v2', 'V2', 'Goal', 'active', '{}', ?, ?)", (now, now)
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-v2', 'run-v2', 'v2', 'V2 Task', '/tmp/TASK.md', '/tmp', NULL, "
            "'running', NULL, 'd-v2-1', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-v2-1', 't-v2', 'run-v2', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'running', 0, NULL, NULL, NULL, ?, ?, NULL)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-d-v2-1', 'd-v2-1', 't-v2', 'run-v2', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"echo\"]', NULL, 1234, 1234, 5678, "
            "'/tmp/w.log', NULL, 'running', NULL, NULL, 0, ?, 0, 0, ?, NULL, NULL)",
            (now, now),
        )
        conn.execute("PRAGMA user_version = 2")
        conn.commit()
        conn.close()

        migrated = MaoStore(v2_dir)
        check_conn = sqlite3.connect(str(db_path))
        self.assertEqual(check_conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(check_conn.execute("PRAGMA foreign_key_check").fetchall(), [])
        idx_row = check_conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_workers_one_active_per_task'"
        ).fetchone()
        self.assertIsNotNone(idx_row)

        # Backfilled created_at matches dispatches.created_at
        w1 = migrated.get_worker("wrk-d-v2-1")
        self.assertEqual(w1["created_at"], now)

        # Partial unique index physically blocks inserting a second active worker for the same task
        check_conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, last_failure, progress_note, progress_updated_at, "
            "created_at, started_at, ended_at) "
            "VALUES ('d-v2-2', 't-v2', 'run-v2', 2, 'd-v2-1', '', '/tmp', '/tmp/TASK.md', "
            "'created', 0, NULL, NULL, NULL, ?, NULL, NULL)",
            (now,),
        )
        _worker_cols = (
            "(worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
            "model, effort, permission_mode, allowed_tools_json, disallowed_tools_json, "
            "skip_permissions, timeout_sec, stall_timeout_sec, command_json, prompt_prefix, "
            "pid, pgid, supervisor_pid, log_file, result_file, status, exit_code, "
            "termination_reason, stalled_alerted, last_heartbeat_at, last_log_size, "
            "last_result_size, started_at, ended_at, released_at, created_at)"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            check_conn.execute(
                f"INSERT INTO workers {_worker_cols} VALUES ('wrk-d-v2-2', 'd-v2-2', 't-v2', 'run-v2', 'generic', 'local', '/tmp', "
                "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"echo\"]', NULL, NULL, NULL, NULL, "
                "'/tmp/w2.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL, ?)",
                (now,),
            )
        # Multiple terminal workers for the same task are still allowed by the partial index
        check_conn.execute(
            f"INSERT INTO workers {_worker_cols} VALUES ('wrk-d-v2-2', 'd-v2-2', 't-v2', 'run-v2', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"echo\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/w2.log', NULL, 'exited', 0, 'normal_exit', 0, NULL, 0, 0, NULL, ?, NULL, ?)",
            (now, now),
        )
        check_conn.commit()
        check_conn.close()

    def test_f02_atomic_start_claim_guards_and_concurrent_worker_start_race(self) -> None:
        run = self.store.create_run(name="F02 Run", run_id="run-f02")
        t1_dir, b1 = self._brief("f02-unit")
        t1 = self.store.create_task(run["run_id"], "f02-unit", str(b1), task_dir=str(t1_dir))
        freeze_report(self.store, t1["task_id"], read=True)

        # 1. allow_supersede_created=False refuses superseding an unstarted 'created' dispatch
        d1 = self.store.create_dispatch(t1["task_id"])
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(t1["task_id"], allow_supersede_created=False)

        with self.assertRaises(ConflictError):
            self.store.create_dispatch(t1["task_id"])
        self._reject_for_retry(d1)
        with self.assertRaises(ConflictError):
            self.store.register_worker(
                d1["dispatch_id"], adapter="generic", workdir=str(t1_dir),
                command=["/bin/true"], log_file=str(t1_dir / "d1.log"), status="starting",
            )

        # 4. Multi-process concurrent `mao worker start` race: both without and with post-create_dispatch delay
        shim_dir = self.tmp_dir / "race_shim"
        shim_dir.mkdir(parents=True, exist_ok=True)
        (shim_dir / "sitecustomize.py").write_text(
            "import time\n"
            "from mao.db import MaoStore\n"
            "_orig_create = MaoStore.create_dispatch\n"
            "def _delayed_create(self, *args, **kwargs):\n"
            "    res = _orig_create(self, *args, **kwargs)\n"
            "    time.sleep(0.15)\n"
            "    return res\n"
            "MaoStore.create_dispatch = _delayed_create\n",
            encoding="utf-8",
        )

        for slug, use_shim in (("f02-race-direct", False), ("f02-race-delayed", True)):
            with self.subTest(slug=slug, use_shim=use_shim):
                t_race_dir, b_race = self._brief(slug)
                t_race = self.store.create_task(
                    run["run_id"], slug, str(b_race), task_dir=str(t_race_dir)
                )
                freeze_report(self.store, t_race["task_id"], read=True)

                def _launch_cli(_idx: int, tid: str = t_race["task_id"], shim: bool = use_shim) -> subprocess.CompletedProcess:
                    env = os.environ.copy()
                    for k in list(env):
                        if k.startswith("MAO_"):
                            del env[k]
                    py_parts = [str(shim_dir), str(REPO_ROOT)] if shim else [str(REPO_ROOT)]
                    env["PYTHONPATH"] = os.pathsep.join(py_parts)
                    return subprocess.run(
                        [
                            sys.executable,
                            "-m",
                            "mao",
                            "--json",
                            "--state-dir",
                            str(self.state_dir),
                            "worker",
                            "start",
                            "--task",
                            tid,
                            "--agent",
                            "generic",
                            "--timeout",
                            "10",
                            "--",
                            sys.executable,
                            "-c",
                            "import time; time.sleep(5)",
                        ],
                        capture_output=True,
                        text=True,
                        env=env,
                        timeout=15,
                    )

                with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                    results = list(ex.map(_launch_cli, range(4)))

                successes = [r for r in results if r.returncode == 0]
                conflicts = [r for r in results if r.returncode == 5]
                self.assertEqual(
                    len(successes),
                    1,
                    f"Expected exactly 1 winning worker start; rcs={[r.returncode for r in results]}, "
                    f"stderrs={[r.stderr for r in results]}",
                )
                self.assertEqual(len(conflicts), 3)

                dispatches = self.store.list_dispatches(task_id=t_race["task_id"])
                workers = [
                    w
                    for w in self.store.list_workers(run_id=run["run_id"])
                    if w["task_id"] == t_race["task_id"]
                ]
                self.assertEqual(len(dispatches), 1)
                self.assertEqual(len(workers), 1)
                self.assertNotEqual(dispatches[0]["status"], "stopped")
                self.assertIn(workers[0]["status"], ("starting", "running"))
                # Clean up winning worker
                self.wm.stop_worker(workers[0]["worker_id"], reason="Test cleanup")

    def test_f03_crash_injection_reconciles_stranded_workers_idempotently(self) -> None:
        run = self.store.create_run(name="F03 Stranded", run_id="run-f03")

        def _make_running_worker(slug: str) -> tuple[Path, dict, dict, dict, dict]:
            t_dir, brief = self._brief(slug)
            task = self.store.create_task(run["run_id"], slug, str(brief), task_dir=str(t_dir))
            freeze_report(self.store, task["task_id"], read=True)
            disp = self.store.create_dispatch(task["task_id"])
            wrk = self.store.register_worker(
                disp["dispatch_id"], status="running",
                **generic_launch_kwargs(self.store, disp, ["/bin/true"]),
            )
            q = self.store.ask_question(
                run["run_id"],
                f"Question on {slug}?",
                asker=wrk["worker_id"],
                dispatch_id=disp["dispatch_id"],
            )["question"]
            return t_dir, task, disp, wrk, q

        # (a) Stranded 'exited' without receipt -> refresh_worker settles unverified + 1 escalation
        _, t_ex, d_ex, w_ex, q_ex = _make_running_worker("f03-exited")
        self.store.claim_worker_terminal(
            w_ex["worker_id"], "exited", exit_code=0, termination_reason="normal_exit"
        )
        self.assertEqual(self.store.get_dispatch(d_ex["dispatch_id"])["status"], "running")
        self.wm.refresh_worker(w_ex["worker_id"])
        self.wm.refresh_worker(w_ex["worker_id"])
        self.assertEqual(self.store.get_dispatch(d_ex["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(t_ex["task_id"])["status"], "running")
        self.assertEqual(self.store.get_question(q_ex["question_id"])["status"], "closed")
        escs_ex = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == d_ex["dispatch_id"]
        ]
        self.assertEqual(len(escs_ex), 0)

        # (b) Stranded 'exited' WITH valid receipt file -> refresh_active_workers ingests receipt
        t_rc_dir, t_rc, d_rc, w_rc, q_rc = _make_running_worker("f03-exited-rcpt")
        rcpt_path = t_rc_dir / f"{d_rc['dispatch_id']}.receipt.json"
        rcpt_path.write_text(
            json.dumps(
                {
                    "dispatch_id": d_rc["dispatch_id"],
                    "launch_token": d_rc["launch_token"],
                    "outcome": "succeeded",
                    "summary": "Recovered receipt after crash",
                    "files_changed": [],
                    "remaining_work": "",
                }
            ),
            encoding="utf-8",
        )
        self.store.claim_worker_terminal(
            w_rc["worker_id"], "exited", exit_code=0, termination_reason="normal_exit"
        )
        self.wm.refresh_active_workers(run_id=run["run_id"])
        self.wm.refresh_active_workers(run_id=run["run_id"])
        self.assertEqual(self.store.get_dispatch(d_rc["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(t_rc["task_id"])["status"], "running")
        self.assertEqual(self.store.get_question(q_rc["question_id"])["status"], "closed")
        done_rc = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["worker_done"])
            if m["dispatch_id"] == d_rc["dispatch_id"]
        ]
        self.assertTrue(self.store.has_receipt(d_rc["dispatch_id"]))
        self.assertEqual(len(done_rc), 0)

        # (c) Stranded 'stopped' -> retried stop_worker settles dispatch='stopped' + 1 info message
        _, t_st, d_st, w_st, q_st = _make_running_worker("f03-stopped")
        self.store.claim_worker_terminal(
            w_st["worker_id"], "stopped", termination_reason="stopped_by_coordinator"
        )
        self.wm.stop_worker(w_st["worker_id"], reason="Retry stop after crash")
        self.wm.stop_worker(w_st["worker_id"], reason="Third stop")
        self.assertEqual(self.store.get_dispatch(d_st["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(t_st["task_id"])["status"], "running")
        self.assertEqual(self.store.get_question(q_st["question_id"])["status"], "closed")
        info_st = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["info"])
            if m["dispatch_id"] == d_st["dispatch_id"]
        ]
        self.assertEqual(len(info_st), 0)

        # (d) Stranded 'abandoned' -> retried abandon_worker settles dispatch='failed' + 1 info message
        _, t_ab, d_ab, w_ab, q_ab = _make_running_worker("f03-abandoned")
        self.store.claim_worker_terminal(
            w_ab["worker_id"], "abandoned", termination_reason="abandoned"
        )
        ab1 = self.wm.abandon_worker(w_ab["worker_id"], reason="Retry abandon after crash")
        ab2 = self.wm.abandon_worker(w_ab["worker_id"], reason="Third abandon")
        self.assertFalse(ab1["already_settled"])
        self.assertTrue(ab2["already_settled"])
        self.assertEqual(self.store.get_dispatch(d_ab["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_dispatch(d_ab["dispatch_id"])["failure_count"], 0)
        self.assertEqual(self.store.get_task(t_ab["task_id"])["status"], "running")
        self.assertEqual(self.store.get_question(q_ab["question_id"])["status"], "closed")
        info_ab = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["info"])
            if m["dispatch_id"] == d_ab["dispatch_id"]
        ]
        self.assertEqual(len(info_ab), 0)

        # (e) Stranded 'timed_out' -> refresh_active_workers settles dispatch='failed' + 1 escalation
        _, t_to, d_to, w_to, q_to = _make_running_worker("f03-timed-out")
        self.store.claim_worker_terminal(
            w_to["worker_id"], "timed_out", termination_reason="timeout"
        )
        self.wm.refresh_active_workers(run_id=run["run_id"])
        self.wm.refresh_worker(w_to["worker_id"])
        self.assertEqual(self.store.get_dispatch(d_to["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_dispatch(d_to["dispatch_id"])["failure_count"], 1)
        self.assertEqual(self.store.get_task(t_to["task_id"])["status"], "running")
        self.assertEqual(self.store.get_question(q_to["question_id"])["status"], "closed")
        escs_to = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == d_to["dispatch_id"]
        ]
        self.assertEqual(len(escs_to), 0)

        # (f) Interrupting stop_worker DURING terminate_process_group still leaves DB atomically settled
        t_int_dir, b_int = self._brief("f03-stop-interrupt")
        t_int = self.store.create_task(run["run_id"], "f03-stop-interrupt", str(b_int), task_dir=str(t_int_dir))
        freeze_report(self.store, t_int["task_id"], read=True)
        d_int = self.store.create_dispatch(t_int["task_id"])
        sleeper_pid = self._spawn_detached_sleeper(30)
        w_int = self.store.register_worker(
            d_int["dispatch_id"],
            adapter="generic",
            workdir=str(t_int_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(t_int_dir / "int.log"),
            pid=sleeper_pid,
            pgid=sleeper_pid,
            status="running",
        )
        q_int = self.store.ask_question(
            run["run_id"], "Will this close?", asker=w_int["worker_id"], dispatch_id=d_int["dispatch_id"]
        )["question"]

        with mock.patch("mao.worker.terminate_process_group", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.wm.stop_worker(w_int["worker_id"], reason="Interrupted stop")

        # Even though terminate_process_group was interrupted, DB is ALREADY completely settled!
        self.assertEqual(self.store.get_worker(w_int["worker_id"])["status"], "stopped")
        self.assertEqual(self.store.get_dispatch(d_int["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(t_int["task_id"])["status"], "running")
        self.assertEqual(self.store.get_question(q_int["question_id"])["status"], "closed")
        info_int_before = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["info"])
            if m["dispatch_id"] == d_int["dispatch_id"]
        ]
        self.assertEqual(len(info_int_before), 1)

        # Retrying stop_worker kills the surviving process without emitting duplicate info messages
        self.wm.stop_worker(w_int["worker_id"], reason="Finish kill")
        self.assertFalse(is_pid_alive(sleeper_pid))
        info_int_after = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["info"])
            if m["dispatch_id"] == d_int["dispatch_id"]
        ]
        self.assertEqual(len(info_int_after), 1)

        # (g) Concurrent reconcilers + wait_worker on a stranded worker settle cleanly with 1 escalation
        _, t_conc, d_conc, w_conc, _ = _make_running_worker("f03-concurrent")
        self.store.claim_worker_terminal(
            w_conc["worker_id"], "exited", exit_code=1, termination_reason="normal_exit"
        )
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            list(
                ex.map(
                    lambda _: WorkerManager(MaoStore(self.state_dir)).refresh_worker(w_conc["worker_id"]),
                    range(6),
                )
            )
        waited = self.wm.wait_worker(w_conc["worker_id"], timeout_sec=5)
        self.assertEqual(waited["dispatch"]["status"], "unverified")
        self.assertEqual(self.store.get_task(t_conc["task_id"])["status"], "running")
        escs_conc = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == d_conc["dispatch_id"]
        ]
        self.assertEqual(len(escs_conc), 0)

    def test_f04_orphan_timeout_ingests_receipt_file_and_respects_cli_receipt(self) -> None:
        run = self.store.create_run(name="F04 Orphan Receipt", run_id="run-f04")

        # Case A: File-based receipt on disk before orphan hits hard timeout
        t_dir, brief = self._brief("f04-file")
        t_down_dir, b_down = self._brief("f04-down")
        t_up = self.store.create_task(run["run_id"], "f04-file", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, t_up["task_id"], read=True)
        t_down = self.store.create_task(
            run["run_id"], "f04-down", str(b_down), task_dir=str(t_down_dir), depends_on=[t_up["task_id"]]
        )
        freeze_report(self.store, t_down["task_id"], read=True)
        disp = self.store.create_dispatch(t_up["task_id"])
        orphan_pid = self._spawn_detached_sleeper(30)
        dead_sup = self._dead_pid()
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            **generic_launch_kwargs(self.store, disp, ["/bin/true"], timeout_sec=1, stall_timeout_sec=60),
            pid=orphan_pid,
            pgid=orphan_pid,
            supervisor_pid=dead_sup,
            status="running",
        )
        self.store.update_worker(wrk["worker_id"], started_at="2020-01-01T00:00:00Z")

        receipt_file = t_dir / f"{disp['dispatch_id']}.receipt.json"
        receipt_file.write_text(
            json.dumps(
                {
                    "dispatch_id": disp["dispatch_id"],
                    "launch_token": disp["launch_token"],
                    "outcome": "succeeded",
                    "summary": "Completed before lingering",
                    "files_changed": [],
                    "remaining_work": "",
                }
            ),
            encoding="utf-8",
        )

        res = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(res["worker"]["status"], "timed_out")
        self.assertFalse(res["pid_alive"])
        self.assertFalse(is_pid_alive(orphan_pid))
        self.assertTrue(res["has_receipt"])
        disp_after = self.store.get_dispatch(disp["dispatch_id"])
        self.assertEqual(disp_after["status"], "unverified")
        self.assertEqual(disp_after["failure_count"], 1)
        self.assertEqual(self.store.get_task(t_up["task_id"])["status"], "running")
        self.assertEqual(self.store.get_task(t_down["task_id"])["status"], "pending")
        escs = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == disp["dispatch_id"]
        ]
        self.assertEqual(len(escs), 1)
        self.assertEqual(escs[0]["subject"], "Worker timed out after recording receipt")

        # Case B: Receipt already recorded via CLI before orphan hits hard timeout
        t2_dir, b2 = self._brief("f04-cli")
        t2 = self.store.create_task(run["run_id"], "f04-cli", str(b2), task_dir=str(t2_dir))
        freeze_report(self.store, t2["task_id"], read=True)
        d2 = self.store.create_dispatch(t2["task_id"])
        orphan_pid2 = self._spawn_detached_sleeper(30)
        w2 = self.store.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            workdir=str(t2_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(t2_dir / "f04-cli.log"),
            timeout_sec=1,
            stall_timeout_sec=60,
            pid=orphan_pid2,
            pgid=orphan_pid2,
            supervisor_pid=dead_sup,
            status="running",
        )
        claim_receipt(self.store, d2["dispatch_id"], "succeeded", "Recorded through Store")
        self.store.update_worker(w2["worker_id"], started_at="2020-01-01T00:00:00Z")

        res2 = self.wm.refresh_worker(w2["worker_id"])
        self.assertEqual(res2["worker"]["status"], "timed_out")
        self.assertFalse(is_pid_alive(orphan_pid2))
        self.assertEqual(self.store.get_dispatch(d2["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_dispatch(d2["dispatch_id"])["failure_count"], 1)
        escs2 = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == d2["dispatch_id"]
        ]
        self.assertEqual(len(escs2), 1)
        self.assertEqual(escs2[0]["subject"], "Worker timed out after recording receipt")

    def test_a01_supervisor_self_records_pid_and_recovers_wedged_starting_workers(self) -> None:
        run = self.store.create_run(name="A01 Supervisor PID", run_id="run-a01")

        # Case A: Even if parent crashes before recording supervisor_pid, supervisor self-records os.getpid()
        t_self_dir, b_self = self._brief("a01-self")
        t_self = self.store.create_task(run["run_id"], "a01-self", str(b_self), task_dir=str(t_self_dir))
        freeze_report(self.store, t_self["task_id"], read=True)
        with mock.patch.object(
            self.store,
            "record_supervisor_pid",
            side_effect=lambda wid, _pid: self.store.get_worker(wid),
        ):
            started = self.wm.start_worker(
                t_self["task_id"],
                adapter="generic",
                timeout_sec=10,
                command_template=[sys.executable, "-c", "import time; time.sleep(5)"],
                wait=False,
            )
        wid_self = started["worker"]["worker_id"]
        deadline = time.monotonic() + 5.0
        w_seen = started["worker"]
        while time.monotonic() < deadline:
            w_seen = self.store.get_worker(wid_self)
            if w_seen["supervisor_pid"] is not None and w_seen["status"] == "running":
                break
            time.sleep(0.05)
        self.assertIsNotNone(w_seen["supervisor_pid"], "Supervisor must self-record its own PID")
        self.assertEqual(w_seen["status"], "running")
        self.wm.stop_worker(wid_self, reason="Cleanup")

        # Case B: Wedged 'starting' worker with supervisor_pid=None recovers after startup grace
        t_null_dir, b_null = self._brief("a01-null")
        t_null = self.store.create_task(run["run_id"], "a01-null", str(b_null), task_dir=str(t_null_dir))
        freeze_report(self.store, t_null["task_id"], read=True)
        d_null = self.store.create_dispatch(t_null["task_id"])
        w_null = self.store.register_worker(
            d_null["dispatch_id"],
            adapter="generic",
            workdir=str(t_null_dir),
            command=["/bin/true"],
            log_file=str(t_null_dir / "null.log"),
            supervisor_pid=None,
            status="starting",
        )
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        stale_spec = specs_dir / f"{w_null['worker_id']}.json"
        stale_spec.write_text("{}", encoding="utf-8")

        # Inside grace window: remains 'starting' (no false positive)
        res_early = self.wm.refresh_worker(w_null["worker_id"])
        self.assertEqual(res_early["worker"]["status"], "starting")
        self.assertTrue(stale_spec.exists())

        # Past startup grace (>30s): recovered cleanly
        conn = sqlite3.connect(str(self.state_dir / "state.db"))
        conn.execute(
            "UPDATE workers SET created_at = '2020-01-01T00:00:00Z' WHERE worker_id = ?",
            (w_null["worker_id"],),
        )
        conn.commit()
        conn.close()

        res_late = self.wm.refresh_worker(w_null["worker_id"])
        self.assertEqual(res_late["worker"]["status"], "exited")
        self.assertEqual(res_late["worker"]["termination_reason"], "startup_timeout")
        self.assertFalse(stale_spec.exists())
        self.assertEqual(self.store.get_dispatch(d_null["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(t_null["task_id"])["status"], "dispatched")
        # The attempt remains fenced until exit is established and it is rejected.
        with self.assertRaises(ConflictError):
            self.store.reopen_task(t_null["task_id"], notes="Attempt to reopen without confirmed exit")

        # Case C: Hung live supervisor stuck in 'starting' past grace is settled and terminated
        t_hung_dir, b_hung = self._brief("a01-hung")
        t_hung = self.store.create_task(run["run_id"], "a01-hung", str(b_hung), task_dir=str(t_hung_dir))
        freeze_report(self.store, t_hung["task_id"], read=True)
        d_hung = self.store.create_dispatch(t_hung["task_id"])
        hung_sup_pid = self._spawn_detached_sleeper(30)
        w_hung = self.store.register_worker(
            d_hung["dispatch_id"],
            adapter="generic",
            workdir=str(t_hung_dir),
            command=["/bin/true"],
            log_file=str(t_hung_dir / "hung.log"),
            supervisor_pid=hung_sup_pid,
            status="starting",
        )
        conn = sqlite3.connect(str(self.state_dir / "state.db"))
        conn.execute(
            "UPDATE workers SET created_at = '2020-01-01T00:00:00Z' WHERE worker_id = ?",
            (w_hung["worker_id"],),
        )
        conn.commit()
        conn.close()

        res_hung = self.wm.refresh_worker(w_hung["worker_id"])
        self.assertEqual(res_hung["worker"]["status"], "exited")
        self.assertEqual(res_hung["worker"]["termination_reason"], "startup_timeout")
        self.assertFalse(is_pid_alive(hung_sup_pid))
        self.assertEqual(self.store.get_dispatch(d_hung["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(t_hung["task_id"])["status"], "dispatched")

        # Case D: Legacy running orphan with supervisor_pid=None past hard timeout is also recovered
        t_leg_dir, b_leg = self._brief("a01-legacy-orphan")
        t_leg = self.store.create_task(run["run_id"], "a01-legacy-orphan", str(b_leg), task_dir=str(t_leg_dir))
        freeze_report(self.store, t_leg["task_id"], read=True)
        d_leg = self.store.create_dispatch(t_leg["task_id"])
        leg_pid = self._spawn_detached_sleeper(30)
        w_leg = self.store.register_worker(
            d_leg["dispatch_id"],
            adapter="generic",
            workdir=str(t_leg_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(t_leg_dir / "leg.log"),
            timeout_sec=1,
            stall_timeout_sec=60,
            pid=leg_pid,
            pgid=leg_pid,
            supervisor_pid=None,
            status="running",
        )
        self.store.update_worker(w_leg["worker_id"], started_at="2020-01-01T00:00:00Z")
        res_leg = self.wm.refresh_worker(w_leg["worker_id"])
        self.assertEqual(res_leg["worker"]["status"], "timed_out")
        self.assertFalse(is_pid_alive(leg_pid))
        self.assertEqual(self.store.get_dispatch(d_leg["dispatch_id"])["status"], "unverified")

    def test_early_receipt_keeps_stall_supervision_active(self) -> None:
        run = self.store.create_run(name="A03 Stall After Receipt", run_id="run-a03")
        t_dir, brief = self._brief("a03-linger")
        task = self.store.create_task(run["run_id"], "a03-linger", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, task["task_id"], read=True)
        disp = self.store.create_dispatch(task["task_id"])
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(t_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(t_dir / "a03.log"),
            timeout_sec=600,
            stall_timeout_sec=1,
            pid=os.getpid(),
            pgid=os.getpgrp(),
            supervisor_pid=os.getpid(),
            status="running",
        )
        claim_receipt(self.store, disp["dispatch_id"], "succeeded", "Early worker claim")
        self.store.update_worker(wrk["worker_id"], last_heartbeat_at="2020-01-01T00:00:00Z")
        refreshed = self.wm.refresh_worker(wrk["worker_id"])
        self.assertTrue(refreshed["stalled"])
        self.assertTrue(refreshed["has_receipt"])
        self.assertEqual(refreshed["worker"]["status"], "stalled")
        self.assertFalse(self.store.claim_worker_stall(wrk["worker_id"])[0])
        self.assertEqual(len(self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])), 1)

    def test_f01_state_dir_specs_logs_and_receipts_posix_permissions(self) -> None:
        if os.name == "nt":
            self.skipTest("POSIX file permissions are not applicable on Windows")

        # 1. Newly created state_dir is 0o700 and state.db is 0o600
        fresh_state = self.tmp_dir / "f01-fresh-state"
        MaoStore(fresh_state)
        self.assertEqual(stat.S_IMODE(fresh_state.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE((fresh_state / "state.db").stat().st_mode), 0o600)

        # 2. Pre-existing 0o777 state_dir owned by current user is tightened to 0o700
        loose_state = self.tmp_dir / "f01-loose-state"
        loose_state.mkdir(parents=True, exist_ok=True)
        os.chmod(loose_state, 0o777)
        self.assertEqual(stat.S_IMODE(loose_state.stat().st_mode), 0o777)
        MaoStore(loose_state)
        self.assertEqual(stat.S_IMODE(loose_state.stat().st_mode), 0o700)

        # 3. Group/world-writable state_dir owned by another UID raises SafetyError
        foreign_state = self.tmp_dir / "f01-foreign-state"
        foreign_state.mkdir(parents=True, exist_ok=True)
        os.chmod(foreign_state, 0o777)
        real_uid = os.getuid()
        with mock.patch("mao.models.os.getuid", return_value=real_uid + 1):
            with self.assertRaises(SafetyError):
                MaoStore(foreign_state)

        # 4. specs/ is 0o700, transient spec JSON is 0o600, log file is 0o600, task_dir mode preserved
        run = self.store.create_run(name="F01 Perms", run_id="run-f01")
        t_dir, brief = self._brief("f01-worker")
        os.chmod(t_dir, 0o755)
        task = self.store.create_task(run["run_id"], "f01-worker", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, task["task_id"], read=True)

        captured_spec_modes: list[int] = []
        orig_popen = subprocess.Popen

        def _inspecting_popen(cmd: list[str], *args: object, **kwargs: object) -> subprocess.Popen:
            if "--spec-file" in cmd:
                spec_idx = cmd.index("--spec-file")
                sp = Path(cmd[spec_idx + 1])
                captured_spec_modes.append(stat.S_IMODE(os.lstat(sp).st_mode))
            return orig_popen(cmd, *args, **kwargs)

        with mock.patch("mao.worker.subprocess.Popen", side_effect=_inspecting_popen):
            started = self.wm.start_worker(
                task["task_id"],
                adapter="generic",
                timeout_sec=15,
                command_template=[sys.executable, "-c", "print('f01-log-line')"],
                wait=True,
            )

        specs_dir = self.state_dir / "specs"
        self.assertEqual(stat.S_IMODE(specs_dir.stat().st_mode), 0o700)
        self.assertEqual(captured_spec_modes, [0o600])
        log_path = Path(started["worker"]["log_file"])
        self.assertTrue(log_path.is_file())
        self.assertEqual(stat.S_IMODE(log_path.stat().st_mode), 0o600)
        # Existing task_dir permissions are intentionally untouched
        self.assertEqual(stat.S_IMODE(t_dir.stat().st_mode), 0o755)

        # 5. CLI receipt --write-file creates both .json and .md files with 0o600
        from mao.cli import _write_receipt_file

        rcpt_res = claim_receipt(self.store, started["dispatch"]["dispatch_id"], "succeeded", "Done with 0600 receipt")
        json_out = t_dir / "written.receipt.json"
        md_out = t_dir / "written.receipt.md"
        _write_receipt_file(json_out, rcpt_res["receipt"])
        _write_receipt_file(md_out, rcpt_res["receipt"])
        self.assertEqual(stat.S_IMODE(json_out.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(md_out.stat().st_mode), 0o600)

    def test_f09_log_receipt_and_spec_paths_refuse_symlinks(self) -> None:
        if os.name == "nt":
            self.skipTest("POSIX symlink O_NOFOLLOW semantics")

        run = self.store.create_run(name="F09 Symlinks", run_id="run-f09")
        outside_dir = self.tmp_dir / "outside"
        outside_dir.mkdir(parents=True, exist_ok=True)

        # 1. Symlinked log file outside task_dir is never written to; worker fails cleanly
        t_log_dir, b_log = self._brief("f09-log")
        t_log = self.store.create_task(run["run_id"], "f09-log", str(b_log), task_dir=str(t_log_dir))
        freeze_report(self.store, t_log["task_id"], read=True)
        decoy_log = outside_dir / "decoy.log"
        decoy_log.write_text("UNTOUCHED\n", encoding="utf-8")
        disp_log_id = "f09-log-disp-01"
        (t_log_dir / f"{disp_log_id}.log").symlink_to(decoy_log)

        res_log = self.wm.start_worker(
            t_log["task_id"],
            adapter="generic",
            dispatch_id=disp_log_id,
            timeout_sec=15,
            command_template=[sys.executable, "-c", "print('APPENDED_BY_MAO')"],
            wait=True,
        )
        self.assertEqual(decoy_log.read_text(encoding="utf-8"), "UNTOUCHED\n")
        self.assertEqual(res_log["worker"]["status"], "exited")
        self.assertEqual(res_log["worker"]["termination_reason"], "spawn_failed")
        self.assertEqual(res_log["dispatch"]["status"], "unverified")
        self.assertEqual(self.store.get_task(t_log["task_id"])["status"], "dispatched")
        # Reading a symlinked log file also refuses to follow it
        read_res = self.wm.read_worker(res_log["worker"]["worker_id"])
        self.assertEqual(read_res["byte_size"], 0)
        self.assertEqual(read_res["log_tail"], "")

        # 2. Symlinked receipt file outside task_dir is refused on auto-ingest and CLI ingest
        t_rcpt_dir, b_rcpt = self._brief("f09-rcpt")
        t_rcpt = self.store.create_task(run["run_id"], "f09-rcpt", str(b_rcpt), task_dir=str(t_rcpt_dir))
        freeze_report(self.store, t_rcpt["task_id"], read=True)
        disp_rcpt_id = "f09-rcpt-disp-01"
        external_rcpt = outside_dir / "external.receipt.json"
        external_rcpt.write_text(
            json.dumps(
                {
                    "dispatch_id": disp_rcpt_id,
                    "outcome": "succeeded",
                    "summary": "Should never be ingested via symlink",
                    "files_changed": [],
                    "remaining_work": "",
                }
            ),
            encoding="utf-8",
        )
        rcpt_link = t_rcpt_dir / f"{disp_rcpt_id}.receipt.json"
        rcpt_link.symlink_to(external_rcpt)

        # Pre-existing symlink at receipt_file is refused before launch (P0-06 + F-09)
        with self.assertRaises(ConflictError) as ctx_pre_link:
            self.wm.start_worker(
                t_rcpt["task_id"],
                adapter="generic",
                dispatch_id=disp_rcpt_id,
                timeout_sec=15,
                command_template=[sys.executable, "-c", "print('worker done')"],
                wait=True,
            )
        self.assertEqual(ctx_pre_link.exception.details.get("reason"), "preexisting_receipt_file")
        self.assertTrue(ctx_pre_link.exception.details.get("is_symlink"))
        rcpt_link.unlink()

        # Worker creating a symlink at $MAO_RECEIPT_FILE during execution is refused on auto-ingest
        res_rcpt = self.wm.start_worker(
            t_rcpt["task_id"],
            adapter="generic",
            dispatch_id=disp_rcpt_id,
            timeout_sec=15,
            command_template=[
                sys.executable,
                "-c",
                "import os, sys; os.symlink(sys.argv[1], os.environ['MAO_RECEIPT_FILE'])",
                str(external_rcpt),
            ],
            wait=True,
        )
        self.assertFalse(self.store.has_receipt(disp_rcpt_id))
        self.assertEqual(res_rcpt["dispatch"]["status"], "unverified")
        self.assertEqual(self.store.get_task(t_rcpt["task_id"])["status"], "running")
        escs = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == disp_rcpt_id
        ]
        self.assertTrue(
            any("Refused unsafe completion receipt file" in m["subject"] for m in escs),
            f"Expected symlink-refusal escalation, got: {escs}",
        )

        # CLI `receipt ingest` rejects symlinked receipt file with exit 2 (validation_error)
        env = os.environ.copy()
        for k in list(env):
            if k.startswith("MAO_"):
                env.pop(k, None)
        env["MAO_STATE_DIR"] = str(self.state_dir)
        ingest_proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--json",
                "receipt",
                "ingest",
                "--dispatch",
                disp_rcpt_id,
                "--file",
                str(rcpt_link),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(ingest_proc.returncode, 2, ingest_proc.stderr)
        self.assertEqual(json.loads(ingest_proc.stderr)["error"]["code"], "validation_error")

        # `_write_receipt_file` refuses symlink target without clobbering outside decoy
        from mao.cli import _write_receipt_file

        decoy_rcpt = outside_dir / "decoy-written.json"
        decoy_rcpt.write_text("KEEP-ME\n", encoding="utf-8")
        write_link = t_rcpt_dir / "write-out.json"
        write_link.symlink_to(decoy_rcpt)
        recorded = claim_receipt(self.store, disp_rcpt_id, "succeeded", "Real receipt")
        with self.assertRaises(ValidationError):
            _write_receipt_file(write_link, recorded["receipt"])
        self.assertEqual(decoy_rcpt.read_text(encoding="utf-8"), "KEEP-ME\n")

        # 3. Pre-planted symlink at specs/<worker_id>.json is refused via O_CREAT|O_EXCL|O_NOFOLLOW
        t_spec_dir, b_spec = self._brief("f09-spec")
        t_spec = self.store.create_task(run["run_id"], "f09-spec", str(b_spec), task_dir=str(t_spec_dir))
        freeze_report(self.store, t_spec["task_id"], read=True)
        disp_spec_id = "f09-spec-disp-01"
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        decoy_spec = outside_dir / "decoy-spec.json"
        decoy_spec.write_text("KEEP-SPEC\n", encoding="utf-8")
        spec_link = specs_dir / f"wrk-{disp_spec_id}.json"
        spec_link.symlink_to(decoy_spec)

        with self.assertRaises(OSError):
            self.wm.start_worker(
                t_spec["task_id"],
                adapter="generic",
                dispatch_id=disp_spec_id,
                timeout_sec=15,
                command_template=[sys.executable, "-c", "print('should not launch')"],
                wait=False,
            )
        self.assertEqual(decoy_spec.read_text(encoding="utf-8"), "KEEP-SPEC\n")
        self.assertTrue(spec_link.is_symlink())
        self.assertEqual(self.store.get_dispatch(disp_spec_id)["status"], "unverified")

    def test_f11_safe_id_validation_and_cwd_independent_local_paths(self) -> None:
        # 1. Unsafe IDs (slashes, '..', leading '.'/'-', whitespace) rejected across all entity types
        bad_ids = [
            "../escape",
            "../../escaped-dispatch",
            "a/b",
            "a\\b",
            "..",
            ".",
            "a..b",
            ".hidden",
            "-leading",
            "has space",
        ]
        for bad in bad_ids:
            with self.subTest(entity="run_id", bad=bad):
                with self.assertRaises(ValidationError):
                    self.store.create_run(name="Bad Run", run_id=bad)

        run = self.store.create_run(name="F11 Paths & IDs", run_id="run-f11")
        t_dir, brief = self._brief("f11-valid")
        for bad in bad_ids:
            with self.subTest(entity="slug", bad=bad):
                with self.assertRaises(ValidationError):
                    self.store.create_task(run["run_id"], bad, str(brief), task_dir=str(t_dir))
            with self.subTest(entity="task_id", bad=bad):
                with self.assertRaises(ValidationError):
                    self.store.create_task(
                        run["run_id"], "f11-ok", str(brief), task_dir=str(t_dir), task_id=bad
                    )

        task = self.store.create_task(run["run_id"], "f11-valid", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, task["task_id"], read=True)
        for bad in bad_ids:
            with self.subTest(entity="dispatch_id", bad=bad):
                with self.assertRaises(ValidationError):
                    self.store.create_dispatch(task["task_id"], dispatch_id=bad)
            with self.subTest(entity="gate_id", bad=bad):
                with self.assertRaises(ValidationError):
                    self.store.create_gate(task["task_id"], "Approve?", gate_id=bad)
            with self.subTest(entity="start_worker_dry_run", bad=bad):
                with self.assertRaises(ValidationError):
                    self.wm.start_worker(
                        task["task_id"],
                        adapter="generic",
                        dispatch_id=bad,
                        command_template=["/bin/true"],
                        dry_run=True,
                    )

        good_disp = self.store.create_dispatch(task["task_id"])
        for bad in bad_ids:
            with self.subTest(entity="worker_id", bad=bad):
                with self.assertRaises(ValidationError):
                    self.store.register_worker(
                        good_disp["dispatch_id"],
                        worker_id=bad,
                        adapter="generic",
                        workdir=str(t_dir),
                        command=["/bin/true"],
                        log_file=str(t_dir / "ok.log"),
                    )

        # CLI rejects traversal --dispatch-id with ValidationError (exit 2) before mutating DB
        env = os.environ.copy()
        for k in list(env):
            if k.startswith("MAO_"):
                env.pop(k, None)
        env["MAO_STATE_DIR"] = str(self.state_dir)
        cli_bad = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--json",
                "worker",
                "start",
                "--task",
                task["task_id"],
                "--agent",
                "generic",
                "--dispatch-id",
                "../escape-cli",
                "--",
                "/bin/true",
            ],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(cli_bad.returncode, 2, cli_bad.stderr)
        self.assertEqual(json.loads(cli_bad.stderr)["error"]["code"], "validation_error")

        # 2. Relative paths canonicalized at task create / worker start survive cwd changes
        rel_root = self.tmp_dir / "rel-workspace"
        rel_task_dir = rel_root / "sub" / "demo"
        rel_task_dir.mkdir(parents=True, exist_ok=True)
        (rel_task_dir / "TASK.md").write_text("# Relative Brief\n", encoding="utf-8")
        other_cwd = self.tmp_dir / "other-cwd"
        other_cwd.mkdir(parents=True, exist_ok=True)

        orig_cwd = os.getcwd()
        try:
            os.chdir(rel_root)
            rel_task = self.store.create_task(
                run["run_id"],
                "f11-rel",
                "./sub/demo/TASK.md",
                task_dir="./sub/demo",
                result_file="./sub/demo/OUT.md",
            )
            freeze_report(self.store, rel_task["task_id"], read=True)
            self.assertTrue(os.path.isabs(rel_task["brief_path"]))
            self.assertTrue(os.path.isabs(rel_task["task_dir"]))
            self.assertTrue(os.path.isabs(rel_task["result_file"]))

            # Launch with relative --workdir and --log-file, then switch cwd before reading/refreshing
            started = self.wm.start_worker(
                rel_task["task_id"],
                adapter="generic",
                workdir="./sub/demo",
                log_file="./sub/demo/rel-worker.log",
                timeout_sec=15,
                command_template=[
                    sys.executable,
                    "-c",
                    (
                        "import pathlib; "
                        "pathlib.Path('OUT.md').write_text('deliverable-ok\\n', encoding='utf-8'); "
                        "print('relative-path-log-output')"
                    ),
                ],
                wait=True,
            )
            self.assertTrue(os.path.isabs(started["worker"]["workdir"]))
            self.assertTrue(os.path.isabs(started["worker"]["log_file"]))
            self.assertTrue(os.path.isabs(started["worker"]["result_file"]))

            # Switch to an unrelated cwd and verify worker read + refresh still see log & result
            os.chdir(other_cwd)
            read_info = self.wm.read_worker(started["worker"]["worker_id"])
            self.assertGreater(read_info["byte_size"], 0)
            self.assertIn("relative-path-log-output", read_info["log_tail"])
            self.assertTrue(read_info["result_exists"])
            self.assertGreater(read_info["result_size"], 0)

            ref_info = self.wm.refresh_worker(started["worker"]["worker_id"])
            self.assertGreater(ref_info["log_size"], 0)
            self.assertGreater(ref_info["result_size"], 0)
        finally:
            os.chdir(orig_cwd)


    def test_f14_wait_worker_deadline_sets_flags_and_cli_nonzero_exit(self) -> None:
        import io
        from contextlib import redirect_stdout
        from mao import cli as mao_cli

        run = self.store.create_run(name="F14 Wait", run_id="run-f14")
        t_dir, brief = self._brief("f14-timeout")
        task = self.store.create_task(run["run_id"], "f14-timeout", str(brief), task_dir=str(t_dir))
        freeze_report(self.store, task["task_id"], read=True)
        disp = self.store.create_dispatch(task["task_id"])
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(t_dir),
            command=["python3", "-c", "sleep"],
            log_file=str(t_dir / "f14.log"),
            timeout_sec=10,
            stall_timeout_sec=60,
            pid=os.getpid(),
            pgid=os.getpgrp(),
            supervisor_pid=os.getpid(),
            status="running",
        )

        # 1. Mock monotonic clock jumping past deadline -> settled=False, wait_timed_out=True
        ticks = iter([1000.0, 2000.0, 2000.0])
        with mock.patch("mao.worker.time.monotonic", side_effect=lambda: next(ticks, 2000.0)):
            res_unsettled = self.wm.wait_worker(wrk["worker_id"], timeout_sec=10)
        self.assertFalse(res_unsettled["settled"])
        self.assertTrue(res_unsettled["wait_timed_out"])
        self.assertEqual(res_unsettled["worker"]["status"], "running")
        self.assertEqual(res_unsettled["dispatch"]["status"], "running")

        # 2. CLI `worker start --wait` returns non-zero (1) when wait_timed_out=True,
        #    while still emitting full JSON payload (in --json) or warning text (in human mode).
        t2_dir, b2 = self._brief("f14-cli")
        t2 = self.store.create_task(run["run_id"], "f14-cli", str(b2), task_dir=str(t2_dir))
        freeze_report(self.store, t2["task_id"], read=True)
        fake_unsettled = {
            "dispatch": res_unsettled["dispatch"],
            "worker": res_unsettled["worker"],
            "receipt": None,
            "settled": False,
            "wait_timed_out": True,
        }
        with mock.patch("mao.cli.WorkerManager.start_worker", return_value=fake_unsettled):
            buf_json = io.StringIO()
            with redirect_stdout(buf_json):
                rc_json = mao_cli.main(
                    [
                        "--json",
                        "--state-dir",
                        str(self.state_dir),
                        "worker",
                        "start",
                        "--task",
                        t2["task_id"],
                        "--agent",
                        "generic",
                        "--wait",
                        "--",
                        "/bin/true",
                    ]
                )
            self.assertEqual(rc_json, 1)
            payload_json = json.loads(buf_json.getvalue())
            self.assertTrue(payload_json["wait_timed_out"])
            self.assertFalse(payload_json["settled"])
            self.assertEqual(payload_json["worker"]["worker_id"], wrk["worker_id"])

            buf_human = io.StringIO()
            with redirect_stdout(buf_human):
                rc_human = mao_cli.main(
                    [
                        "--state-dir",
                        str(self.state_dir),
                        "worker",
                        "start",
                        "--task",
                        t2["task_id"],
                        "--agent",
                        "generic",
                        "--wait",
                        "--",
                        "/bin/true",
                    ]
                )
            self.assertEqual(rc_human, 1)
            self.assertIn("--wait deadline exceeded", buf_human.getvalue())

        # 3. Once worker and dispatch settle, wait_worker reports settled=True, wait_timed_out=False
        claim_receipt(self.store, disp["dispatch_id"], "succeeded", "Finished")
        self.store.claim_worker_terminal(
            wrk["worker_id"], "exited", exit_code=0, termination_reason="normal_exit"
        )
        res_settled = self.wm.wait_worker(wrk["worker_id"], timeout_sec=10)
        self.assertFalse(res_settled["settled"])
        self.assertFalse(res_settled["process_exited"])
        self.assertFalse(res_settled["wait_timed_out"])

    def test_a05_macos_ps_zombie_detection_and_parser(self) -> None:
        from mao import models as mao_models

        # 1. Unit tests for BSD/macOS ps stat parser (portable across Linux & macOS)
        for dead in ("Z", "Z+  \n", "ZN\n", "X", "x"):
            self.assertTrue(mao_models._is_ps_stat_dead(dead), f"Expected dead for {dead!r}")
        for alive in ("S", "S+", "Ss", "R+", "SNs", ""):
            self.assertFalse(mao_models._is_ps_stat_dead(alive), f"Expected alive for {alive!r}")

        # 2. Deterministic mocked darwin branch (verifies fallback even when run on Linux CI)
        fake_zombie = subprocess.CompletedProcess(["ps"], 0, stdout="Z+  \n", stderr="")
        fake_live = subprocess.CompletedProcess(["ps"], 0, stdout="S+  \n", stderr="")
        with mock.patch("mao.models.sys.platform", "darwin"), mock.patch(
            "mao.models.os.kill", return_value=None
        ), mock.patch("mao.models.Path.is_file", return_value=False):
            with mock.patch("mao.models.subprocess.run", return_value=fake_zombie):
                self.assertFalse(mao_models.is_pid_alive(999999))
            with mock.patch("mao.models.subprocess.run", return_value=fake_live):
                self.assertTrue(mao_models.is_pid_alive(999999))

        # 3. Live unreaped zombie child check on macOS
        if sys.platform == "darwin":
            proc = subprocess.Popen([sys.executable, "-c", "pass"])
            try:
                deadline = time.monotonic() + 2.0
                # Wait until the child has actually exited and become a zombie (without reaping it)
                ps_state = ""
                while time.monotonic() < deadline:
                    chk = subprocess.run(
                        ["/bin/ps", "-o", "stat=", "-p", str(proc.pid)],
                        capture_output=True,
                        text=True,
                        timeout=2.0,
                    )
                    ps_state = chk.stdout.strip()
                    if ps_state.startswith("Z"):
                        break
                    time.sleep(0.02)
                self.assertTrue(
                    ps_state.startswith("Z"),
                    f"Expected unreaped child to enter zombie state, got {ps_state!r}",
                )
                self.assertFalse(
                    mao_models.is_pid_alive(proc.pid),
                    "is_pid_alive must return False for unreaped macOS zombie",
                )
            finally:
                proc.wait(timeout=5)

    def test_f15_v3_to_v4_migration_and_numeric_check_constraints(self) -> None:
        v3_dir = self.tmp_dir / "v3-state"
        v3_dir.mkdir(parents=True, exist_ok=True)
        db_path = v3_dir / "state.db"
        now = "2026-02-01T12:00:00Z"

        # Construct a genuine schema v3 database (with workers.created_at & active unique index,
        # but WITHOUT numeric CHECK constraints on dispatches/workers).
        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "CREATE TABLE runs (run_id TEXT PRIMARY KEY, name TEXT NOT NULL, objective TEXT NOT NULL DEFAULT '', "
            "status TEXT NOT NULL CHECK(status IN ('active','stopped','completed')), metadata_json TEXT NOT NULL DEFAULT '{}', "
            "created_at TEXT NOT NULL, updated_at TEXT NOT NULL)"
        )
        conn.execute(
            "CREATE TABLE tasks (task_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), "
            "slug TEXT NOT NULL, title TEXT NOT NULL, brief_path TEXT NOT NULL, task_dir TEXT NOT NULL, "
            "result_file TEXT, status TEXT NOT NULL CHECK(status IN ('pending','ready','dispatched','running','completed','failed','blocked')), "
            "pre_block_status TEXT, current_dispatch_id TEXT, "
            "verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')), "
            "verification_notes TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL, UNIQUE(run_id, slug))"
        )
        conn.execute(
            "CREATE TABLE task_dependencies (task_id TEXT NOT NULL REFERENCES tasks(task_id), "
            "depends_on_task_id TEXT NOT NULL REFERENCES tasks(task_id), PRIMARY KEY (task_id, depends_on_task_id))"
        )
        conn.execute(
            "CREATE TABLE dispatches (dispatch_id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(task_id), "
            "run_id TEXT NOT NULL REFERENCES runs(run_id), attempt INTEGER NOT NULL, "
            "retry_of TEXT REFERENCES dispatches(dispatch_id), change_summary TEXT NOT NULL DEFAULT '', "
            "task_dir TEXT NOT NULL, brief_path TEXT NOT NULL, "
            "status TEXT NOT NULL CHECK(status IN ('created','running','completed','failed','stopped','stalled','unverified','circuit_broken')), "
            "failure_count INTEGER NOT NULL DEFAULT 0, last_failure TEXT, progress_note TEXT, progress_updated_at TEXT, "
            "created_at TEXT NOT NULL, started_at TEXT, ended_at TEXT)"
        )
        conn.execute(
            "CREATE TABLE workers (worker_id TEXT PRIMARY KEY, dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id), "
            "task_id TEXT NOT NULL REFERENCES tasks(task_id), run_id TEXT NOT NULL REFERENCES runs(run_id), "
            "adapter TEXT NOT NULL CHECK(adapter IN ('claude','agy','generic')), host TEXT NOT NULL DEFAULT 'local', "
            "workdir TEXT NOT NULL, model TEXT, effort TEXT, permission_mode TEXT, "
            "allowed_tools_json TEXT NOT NULL DEFAULT '[]', disallowed_tools_json TEXT NOT NULL DEFAULT '[]', "
            "skip_permissions INTEGER NOT NULL DEFAULT 0, timeout_sec INTEGER NOT NULL, stall_timeout_sec INTEGER NOT NULL, "
            "command_json TEXT NOT NULL, prompt_prefix TEXT, pid INTEGER, pgid INTEGER, supervisor_pid INTEGER, "
            "log_file TEXT NOT NULL, result_file TEXT, "
            "status TEXT NOT NULL CHECK(status IN ('starting','running','exited','stopped','timed_out','stalled','released','abandoned')), "
            "exit_code INTEGER, termination_reason TEXT, stalled_alerted INTEGER NOT NULL DEFAULT 0, "
            "last_heartbeat_at TEXT, last_log_size INTEGER NOT NULL DEFAULT 0, last_result_size INTEGER NOT NULL DEFAULT 0, "
            "started_at TEXT, ended_at TEXT, released_at TEXT, created_at TEXT)"
        )
        conn.execute(
            "CREATE UNIQUE INDEX idx_workers_one_active_per_task ON workers(task_id) "
            "WHERE status IN ('starting', 'running', 'stalled')"
        )
        conn.execute("INSERT INTO runs VALUES ('run-v3', 'V3', 'Goal', 'active', '{}', ?, ?)", (now, now))
        conn.execute(
            "INSERT INTO tasks VALUES ('t-v3', 'run-v3', 'v3', 'V3 Task', '/tmp/TASK.md', '/tmp', NULL, "
            "'running', NULL, 'd-v3-1', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-v3-1', 't-v3', 'run-v3', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'running', 0, NULL, NULL, NULL, ?, ?, NULL)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-d-v3-1', 'd-v3-1', 't-v3', 'run-v3', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"echo\"]', NULL, 1234, 1234, 5678, "
            "'/tmp/w.log', NULL, 'running', NULL, NULL, 0, ?, 0, 0, ?, NULL, NULL, ?)",
            (now, now, now),
        )
        conn.execute("PRAGMA user_version = 3")
        conn.commit()
        conn.close()

        migrated = MaoStore(v3_dir)
        self.assertEqual(migrated.get_dispatch("d-v3-1")["attempt"], 1)
        self.assertEqual(migrated.get_worker("wrk-d-v3-1")["created_at"], now)

        # Verify migrated v4 schema enforces numeric CHECKs AND preserves idx_workers_one_active_per_task
        chk = sqlite3.connect(str(db_path))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertIsNotNone(
            chk.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_workers_one_active_per_task'"
            ).fetchone()
        )
        # attempt < 1 rejected at SQL level
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute(
                "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
                "task_dir, brief_path, status, failure_count, last_failure, progress_note, progress_updated_at, "
                "created_at, started_at, ended_at) "
                "VALUES ('d-bad-att', 't-v3', 'run-v3', 0, NULL, '', '/tmp', "
                "'/tmp/TASK.md', 'created', 0, NULL, NULL, NULL, ?, NULL, NULL)",
                (now,),
            )
        # failure_count < 0 rejected at SQL level
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute(
                "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
                "task_dir, brief_path, status, failure_count, last_failure, progress_note, progress_updated_at, "
                "created_at, started_at, ended_at) "
                "VALUES ('d-bad-fc', 't-v3', 'run-v3', 2, NULL, '', '/tmp', "
                "'/tmp/TASK.md', 'created', -1, NULL, NULL, NULL, ?, NULL, NULL)",
                (now,),
            )
        # timeout_sec <= 0 and stall_timeout_sec <= 0 rejected at SQL level
        chk.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, last_failure, progress_note, progress_updated_at, "
            "created_at, started_at, ended_at) "
            "VALUES ('d-v3-2', 't-v3', 'run-v3', 2, 'd-v3-1', '', '/tmp', "
            "'/tmp/TASK.md', 'created', 0, NULL, NULL, NULL, ?, NULL, NULL)",
            (now,),
        )
        _worker_cols = (
            "(worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
            "model, effort, permission_mode, allowed_tools_json, disallowed_tools_json, "
            "skip_permissions, timeout_sec, stall_timeout_sec, command_json, prompt_prefix, "
            "pid, pgid, supervisor_pid, log_file, result_file, status, exit_code, "
            "termination_reason, stalled_alerted, last_heartbeat_at, last_log_size, "
            "last_result_size, started_at, ended_at, released_at, created_at)"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute(
                f"INSERT INTO workers {_worker_cols} VALUES ('wrk-bad-to', 'd-v3-2', 't-v3', 'run-v3', 'generic', 'local', '/tmp', "
                "NULL, NULL, NULL, '[]', '[]', 0, 0, 30, '[\"echo\"]', NULL, NULL, NULL, NULL, "
                "'/tmp/w2.log', NULL, 'exited', 0, 'normal_exit', 0, NULL, 0, 0, NULL, ?, NULL, ?)",
                (now, now),
            )
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute(
                f"INSERT INTO workers {_worker_cols} VALUES ('wrk-bad-stall', 'd-v3-2', 't-v3', 'run-v3', 'generic', 'local', '/tmp', "
                "NULL, NULL, NULL, '[]', '[]', 0, 60, 0, '[\"echo\"]', NULL, NULL, NULL, NULL, "
                "'/tmp/w2.log', NULL, 'exited', 0, 'normal_exit', 0, NULL, 0, 0, NULL, ?, NULL, ?)",
                (now, now),
            )
        chk.close()


if __name__ == "__main__":
    unittest.main()
