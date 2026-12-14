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

from mao._supervisor import _is_proc_stat_dead, is_pid_alive, terminate_process_group
from mao.db import MaoStore
from mao.errors import ConflictError
from mao.models import SCHEMA_VERSION, utc_now_iso
from mao.worker import WorkerManager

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
        self.assertEqual(migrated.get_receipt("d-v0")["summary"], "All done")
        msgs = migrated.list_messages(run_id="run-v0")
        self.assertEqual(len(msgs), 1)
        self.assertIsNone(msgs[0]["thread_id"])

        # New enum values ('circuit_broken' and 'abandoned') work on migrated tables
        t2_dir, t2_brief = self._brief("post-mig")
        t2 = migrated.create_task("run-v0", "post-mig", str(t2_brief), task_dir=str(t2_dir))
        d2 = migrated.create_dispatch(t2["task_id"])
        w2 = migrated.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            workdir=str(t2_dir),
            command=["/bin/true"],
            log_file=str(t2_dir / "w2.log"),
            status="running",
        )
        claimed_w, w2_after = migrated.claim_worker_terminal(
            w2["worker_id"], "abandoned", termination_reason="abandoned"
        )
        self.assertTrue(claimed_w)
        self.assertEqual(w2_after["status"], "abandoned")
        claimed_d, d2_after = migrated.claim_dispatch_terminal(
            d2["dispatch_id"], "circuit_broken", last_failure="3 strikes"
        )
        self.assertTrue(claimed_d)
        self.assertEqual(d2_after["status"], "circuit_broken")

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
        self.assertEqual(self.store.get_dispatch(disp["dispatch_id"])["status"], "failed")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "failed")

        # Repeated refresh must not emit duplicate escalations
        self.wm.refresh_worker(wrk["worker_id"])
        escs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        self.assertEqual(len(escs), 1)
        self.assertIn("supervisor crashed", escs[0]["subject"].lower())

    def test_crash_recovery_orphaned_child_past_hard_timeout(self) -> None:
        run = self.store.create_run(name="Orphan Timeout", run_id="run-orphan-to")
        task_dir, brief = self._brief("orphan")
        task = self.store.create_task(run["run_id"], "orphan", str(brief), task_dir=str(task_dir))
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
        self.assertEqual(self.store.get_dispatch(disp["dispatch_id"])["status"], "failed")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "failed")
        escs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        self.assertEqual(len(escs), 1)
        self.assertEqual(escs[0]["subject"], "Worker timed out")

    def test_start_worker_spawn_failure_leaves_no_orphan_starting_rows(self) -> None:
        run = self.store.create_run(name="Spawn Fail", run_id="run-spawn-fail")
        task_dir, brief = self._brief("spawn-fail")
        task = self.store.create_task(run["run_id"], "spawn-fail", str(brief), task_dir=str(task_dir))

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
        self.assertEqual(dispatches[0]["status"], "failed")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "failed")

    # ------------------------------------------------------------------
    # 4. Run lifecycle guards, completion/resume, and DAG convergence
    # ------------------------------------------------------------------

    def test_stopped_and_completed_run_guards_resume_and_convergence(self) -> None:
        run = self.store.create_run(name="Lifecycle Run", run_id="run-life")
        self.assertEqual(self.store.show_run(run["run_id"])["convergence"], "empty")

        t1_dir, t1_brief = self._brief("t1")
        t1 = self.store.create_task(run["run_id"], "t1", str(t1_brief), task_dir=str(t1_dir), task_id="T1")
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
        self.store.record_receipt(d1["dispatch_id"], "succeeded", "Done T1")

        shown = self.store.show_run(run["run_id"])
        self.assertEqual(shown["convergence"], "all_done")
        self.assertTrue(shown["all_succeeded"])

        completed = self.store.complete_run(run["run_id"])
        self.assertEqual(completed["status"], "completed")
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

        # Complete GA -> adding dependency onto completed GA must raise ConflictError
        disp = self.store.create_dispatch("GA")
        self.store.record_receipt(disp["dispatch_id"], "succeeded", "GA done")
        with self.assertRaises(ConflictError):
            self.store.add_dependency("GA", "GB")

        # Open gate on GB, then settle GB (failed via dispatch receipt), then resolve gate ->
        # late gate resolution MUST NOT overwrite GB from 'failed' back to 'ready'.
        d_gb = self.store.create_dispatch("GB")
        gate = self.store.create_gate("GB", "Check?", options=["ok", "no"])
        self.assertEqual(self.store.get_task("GB")["status"], "blocked")
        self.store.record_receipt(d_gb["dispatch_id"], "failed", "Worker failed while gated")
        self.assertEqual(self.store.get_task("GB")["status"], "failed")

        res = self.store.resolve_gate(gate["gate_id"], "ok")
        self.assertEqual(res["task_status"], "failed")
        self.assertEqual(self.store.get_task("GB")["status"], "failed")

    def test_remote_ssh_worker_does_not_stat_local_result_file(self) -> None:
        run = self.store.create_run(name="Remote Stat Run", run_id="run-remote")
        task_dir, brief = self._brief("remote-task")
        # Create a local file at the exact path configured as result_file for a REMOTE worker
        local_decoy = task_dir / "RESULT.md"
        local_decoy.write_text("local decoy content that should be ignored\n", encoding="utf-8")

        task = self.store.create_task(
            run["run_id"],
            "remote-task",
            str(brief),
            task_dir=str(task_dir),
            result_file=str(local_decoy),
        )
        disp = self.store.create_dispatch(task["task_id"])
        # Use our own test process PID so pid_alive is True while refreshing
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            host="gpu-box",
            workdir="/remote/work",
            command=["ssh", "gpu-box", "echo"],
            log_file=str(task_dir / "remote.log"),
            result_file=str(local_decoy),
            pid=os.getpid(),
            pgid=os.getpgrp(),
            status="running",
        )

        refreshed = self.wm.refresh_worker(wrk["worker_id"])
        self.assertIsNone(refreshed["result_size"])
        self.assertEqual(refreshed["worker"]["last_result_size"], 0)

        read_out = self.wm.read_worker(wrk["worker_id"])
        self.assertFalse(read_out["result_exists"])
        self.assertIsNone(read_out["result_size"])

    # ------------------------------------------------------------------
    # 6. Receipt fencing, open-gate run completion, /proc parser, macOS reap, concurrency
    # ------------------------------------------------------------------

    def test_record_receipt_fences_abandoned_stopped_timed_out_and_circuit_broken_but_allows_unverified(
        self,
    ) -> None:
        run = self.store.create_run(name="Fence Run", run_id="run-fence")
        d1_dir, b1 = self._brief("f-ab")
        d2_dir, b2 = self._brief("f-down")
        t1 = self.store.create_task(run["run_id"], "f-ab", str(b1), task_dir=str(d1_dir), task_id="F_AB")
        t2 = self.store.create_task(
            run["run_id"], "f-down", str(b2), task_dir=str(d2_dir), depends_on=["F_AB"], task_id="F_DOWN"
        )

        # 1. Abandoned worker -> receipt MUST be rejected and downstream MUST stay pending
        disp_ab = self.store.create_dispatch(t1["task_id"])
        w_ab = self.store.register_worker(
            disp_ab["dispatch_id"],
            adapter="generic",
            workdir=str(d1_dir),
            command=["/bin/true"],
            log_file=str(d1_dir / "ab.log"),
            status="running",
        )
        self.wm.abandon_worker(w_ab["worker_id"], reason="Fenced")
        with self.assertRaises(ConflictError):
            self.store.record_receipt(disp_ab["dispatch_id"], "succeeded", "Late abandoned report")
        self.assertEqual(self.store.get_dispatch(disp_ab["dispatch_id"])["status"], "failed")
        self.assertEqual(self.store.get_task("F_AB")["status"], "failed")
        self.assertEqual(self.store.get_task("F_DOWN")["status"], "pending")

        # 2. Stopped worker -> receipt MUST be rejected
        d_st_dir, b_st = self._brief("f-stop")
        t_st = self.store.create_task(run["run_id"], "f-stop", str(b_st), task_dir=str(d_st_dir))
        disp_st = self.store.create_dispatch(t_st["task_id"])
        w_st = self.store.register_worker(
            disp_st["dispatch_id"],
            adapter="generic",
            workdir=str(d_st_dir),
            command=["/bin/true"],
            log_file=str(d_st_dir / "st.log"),
            status="running",
        )
        self.wm.stop_worker(w_st["worker_id"], reason="Halted")
        with self.assertRaises(ConflictError):
            self.store.record_receipt(disp_st["dispatch_id"], "succeeded", "Late stopped report")
        self.assertEqual(self.store.get_dispatch(disp_st["dispatch_id"])["status"], "stopped")

        # 3. Circuit-broken dispatch -> receipt MUST be rejected
        d_cb_dir, b_cb = self._brief("f-cb")
        t_cb = self.store.create_task(run["run_id"], "f-cb", str(b_cb), task_dir=str(d_cb_dir))
        disp_cb = self.store.create_dispatch(t_cb["task_id"])
        self.store.claim_dispatch_terminal(disp_cb["dispatch_id"], "circuit_broken", last_failure="3 strikes")
        with self.assertRaises(ConflictError):
            self.store.record_receipt(disp_cb["dispatch_id"], "succeeded", "Late cb report")
        self.assertEqual(self.store.get_dispatch(disp_cb["dispatch_id"])["status"], "circuit_broken")

        # 4. Unverified current dispatch (e.g. remote SSH manual ingest) -> ALLOWED and resets failure_count
        d_unv_dir, b_unv = self._brief("f-unv")
        t_unv = self.store.create_task(run["run_id"], "f-unv", str(b_unv), task_dir=str(d_unv_dir))
        disp_unv = self.store.create_dispatch(t_unv["task_id"])
        self.store.register_worker(
            disp_unv["dispatch_id"],
            adapter="generic",
            host="remote-box",
            workdir="/remote",
            command=["ssh", "remote-box", "true"],
            log_file=str(d_unv_dir / "unv.log"),
            status="exited",
        )
        self.store.claim_dispatch_terminal(
            disp_unv["dispatch_id"], "unverified", last_failure="No local receipt", increment_failure=True
        )
        self.store.mark_task_failed_if_current(t_unv["task_id"], disp_unv["dispatch_id"])
        rcpt_res = self.store.record_receipt(
            disp_unv["dispatch_id"], "succeeded", "Manually ingested remote receipt"
        )
        self.assertEqual(rcpt_res["receipt"]["outcome"], "succeeded")
        disp_after = self.store.get_dispatch(disp_unv["dispatch_id"])
        self.assertEqual(disp_after["status"], "completed")
        self.assertEqual(disp_after["failure_count"], 0)
        self.assertIsNone(disp_after["last_failure"])
        self.assertEqual(self.store.get_task(t_unv["task_id"])["status"], "completed")

    def test_complete_run_rejects_open_gates_without_force_and_allows_with_force(self) -> None:
        run = self.store.create_run(name="Open Gate Complete", run_id="run-open-gate")
        t_dir, brief = self._brief("og")
        t = self.store.create_task(run["run_id"], "og", str(brief), task_dir=str(t_dir))
        disp = self.store.create_dispatch(t["task_id"])
        self.store.create_gate(t["task_id"], "Still unresolved?")
        # Settle task to failed while gate stays open
        self.store.record_receipt(disp["dispatch_id"], "failed", "Failed while gated")
        self.assertEqual(self.store.get_task(t["task_id"])["status"], "failed")

        with self.assertRaises(ConflictError) as ctx:
            self.store.complete_run(run["run_id"], force=False)
        self.assertEqual(ctx.exception.details.get("open_gates"), 1)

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


if __name__ == "__main__":
    unittest.main()
