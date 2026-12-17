"""Regression tests for Batch 3 confirmed P0 fixes: P0-01, P0-02, P0-03, and schema v6."""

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
import textwrap
import time
import unittest
from unittest import mock

from mao._supervisor import (
    is_pid_alive,
    run_supervisor,
    terminate_process_group,
)
from mao.adapters import _REMOTE_PYTHON_TIMEOUT_SCRIPT, wrap_ssh_command
from mao.db import (
    MaoStore,
    _REQUIRED_INDEXES,
    _REQUIRED_TABLE_COLUMNS,
    _inspect_schema_gaps_conn,
)
from mao.errors import ConflictError, MaoError
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    SCHEMA_VERSION,
    _parse_proc_stat,
    compute_worker_liveness,
    get_process_start_token,
    is_confirmed_remote_exit,
    is_pgid_alive,
    list_live_pgid_pids,
    utc_now_iso,
)
from mao.worker import WorkerManager, _is_confirmed_remote_exit

REPO_ROOT = Path(__file__).resolve().parent.parent


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("MAO_")}
    existing = env.get("PYTHONPATH", "")
    parts = [p for p in existing.split(os.pathsep) if p] if existing else []
    if str(REPO_ROOT) not in parts:
        parts.insert(0, str(REPO_ROOT))
    env["PYTHONPATH"] = os.pathsep.join(parts)
    if extra:
        env.update(extra)
    return env


def _wait_for_file(path: Path, timeout_sec: float = 5.0) -> str:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if path.exists():
            txt = path.read_text(encoding="utf-8").strip()
            if txt:
                return txt
        time.sleep(0.02)
    raise AssertionError(f"Timed out waiting for file {path}")


class _Batch3BaseTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / ".mao"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)
        self._extra_pids_to_kill: list[int] = []

    def tearDown(self) -> None:
        try:
            for w in self.store.list_workers():
                pid = w.get("pid")
                pgid = w.get("pgid")
                sup = w.get("supervisor_pid")
                if pid or pgid:
                    terminate_process_group(pid, pgid, grace_sec=0.3)
                if sup and sup != os.getpid() and is_pid_alive(sup):
                    try:
                        os.kill(sup, signal.SIGKILL)
                    except OSError:
                        pass
            for proc in list(self.wm._spawned_supervisors.values()):
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    try:
                        proc.kill()
                        proc.wait(timeout=1.0)
                    except OSError:
                        pass
            self.wm._reap_finished_supervisors()
        except Exception:
            pass
        for pid in self._extra_pids_to_kill:
            if pid != os.getpid():
                terminate_process_group(pid, pid, grace_sec=0.3)
        self._tmp.cleanup()

    def _brief(self, slug: str) -> tuple[Path, Path]:
        t_dir = self.tmp_dir / slug
        t_dir.mkdir(parents=True, exist_ok=True)
        brief = t_dir / "TASK.md"
        brief.write_text(f"# Task {slug}\n", encoding="utf-8")
        return t_dir, brief

    def _run_cli(
        self,
        *args: str,
        expect_ok: bool = True,
        extra_env: dict[str, str] | None = None,
    ) -> tuple[int, dict | None, str, str]:
        cmd = [
            sys.executable,
            "-m",
            "mao",
            "--json",
            "--state-dir",
            str(self.state_dir),
            *args,
        ]
        proc = subprocess.run(
            cmd,
            cwd=str(self.tmp_dir),
            env=_clean_env(extra_env),
            capture_output=True,
            text=True,
            timeout=20,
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


class TestP001PipeSyncedStartupAndClaimCleanup(_Batch3BaseTest):
    """P0-01: pre-exec pipe handshake, claim_worker_running error cleanup, and unverifiable crashes."""

    def test_p0_01_supervisor_sigkill_before_claim_prevents_orphan_agent_and_marks_unverifiable(
        self,
    ) -> None:
        """Exact probe_p01.py scenario: SIGKILL supervisor right at claim_worker_running entry."""
        run = self.store.create_run(name="P0-01 Probe", run_id="run-p01-sigkill")
        t_dir, brief = self._brief("p01-sigkill")
        task = self.store.create_task(
            run["run_id"], "p01-sigkill", str(brief), task_dir=str(t_dir)
        )
        disp = self.store.create_dispatch(task["task_id"])
        agent_pid_file = t_dir / "child1.pid"
        agent_script = (
            f"import os, pathlib, time; "
            f"pathlib.Path({str(agent_pid_file)!r}).write_text(str(os.getpid())); "
            f"time.sleep(30)"
        )
        log_file = t_dir / f"{disp['dispatch_id']}.log"
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(t_dir),
            command=[sys.executable, "-c", agent_script],
            log_file=str(log_file),
            timeout_sec=30,
            stall_timeout_sec=30,
            status="starting",
        )
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        spec_path = specs_dir / f"{wrk['worker_id']}.json"
        spec_payload = {
            "worker_id": wrk["worker_id"],
            "dispatch_id": disp["dispatch_id"],
            "launch_token": disp["launch_token"],
            "task_id": task["task_id"],
            "run_id": run["run_id"],
            "adapter": "generic",
            "host": "local",
            "workdir": str(t_dir),
            "exec_command": [sys.executable, "-c", agent_script],
            "env": {},
            "log_file": str(log_file),
            "result_file": None,
            "receipt_file": str(t_dir / f"{disp['dispatch_id']}.receipt.json"),
            "timeout_sec": 30,
        }
        spec_path.write_text(json.dumps(spec_payload), encoding="utf-8")

        # Run real supervisor subprocess that SIGKILLs itself at entry to claim_worker_running
        # (after Popen of the pre-exec helper, before SQLite commit).
        fault_driver = textwrap.dedent(
            """
            import os, pathlib, signal, sys
            from mao.db import MaoStore
            from mao._supervisor import run_supervisor

            orig = MaoStore.claim_worker_running
            def _crash_before_commit(self, *args, **kwargs):
                os.kill(os.getpid(), signal.SIGKILL)
                return orig(self, *args, **kwargs)
            MaoStore.claim_worker_running = _crash_before_commit
            sys.exit(run_supervisor(
                state_dir=pathlib.Path(sys.argv[1]),
                worker_id=sys.argv[2],
                spec_file=pathlib.Path(sys.argv[3]),
            ))
            """
        )
        with subprocess.Popen(
            [
                sys.executable,
                "-c",
                fault_driver,
                str(self.state_dir),
                wrk["worker_id"],
                str(spec_path),
            ],
            env=_clean_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        ) as sup_proc:
            rc = sup_proc.wait(timeout=10)
        self.assertEqual(rc, -signal.SIGKILL)

        # Give the pre-exec helper ample time; because ack_w closed on SIGKILL without ACK,
        # the helper MUST exit cleanly without ever executing the agent command!
        time.sleep(0.4)
        self.assertFalse(
            agent_pid_file.exists(),
            "Pre-exec helper must NOT execute the agent when supervisor is SIGKILLed before DB claim",
        )

        # Recovery settles supervisor_crashed with liveness='unverifiable' (never 'exited').
        ref = self.wm.refresh_worker(wrk["worker_id"])
        self.assertEqual(ref["worker"]["status"], "exited")
        self.assertEqual(ref["worker"]["termination_reason"], "supervisor_crashed")
        self.assertIsNone(ref["worker"]["pid"])
        self.assertIsNone(ref["worker"]["pgid"])
        self.assertIsNone(ref["worker"]["exit_confirmed_at"])
        self.assertEqual(ref["liveness"], "unverifiable")
        self.assertIsNone(ref["next_action"])

        # Release without --force is refused on unverifiable supervisor_crashed.
        with self.assertRaises(ConflictError):
            self.wm.release_worker(wrk["worker_id"])

        # Retry without --override-prior-worker is blocked by P0-02/P0-01 guard.
        with self.assertRaises(ConflictError) as ctx:
            self.wm.start_worker(
                task["task_id"],
                adapter="generic",
                command_template=[sys.executable, "-c", "print('retry')"],
                wait=True,
            )
        self.assertEqual(ctx.exception.details.get("reason"), "prior_worker_not_confirmed_exited")

        # Retry WITH explicit audited override succeeds and records audit trail.
        retry_res = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "print('retry-ok')"],
            override_prior_worker=True,
            wait=True,
        )
        self.assertTrue(retry_res["settled"])
        self.assertTrue(retry_res["dispatch"]["prior_worker_override"])
        ov_ids = [
            item["worker_id"]
            for item in retry_res["dispatch"]["prior_worker_override_details"][
                "overridden_workers"
            ]
        ]
        self.assertIn(wrk["worker_id"], ov_ids)
        audit_msgs = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["info"])
            if m.get("payload", {}).get("reason") == "prior_worker_override"
        ]
        self.assertEqual(len(audit_msgs), 1)

    def test_p0_01_claim_worker_running_sqlite_error_terminates_helper_without_exec(
        self,
    ) -> None:
        """OperationalError inside claim_worker_running must terminate helper without exec'ing agent."""
        run = self.store.create_run(name="P0-01 DB Error", run_id="run-p01-dberr")
        t_dir, brief = self._brief("p01-dberr")
        task = self.store.create_task(
            run["run_id"], "p01-dberr", str(brief), task_dir=str(t_dir)
        )
        disp = self.store.create_dispatch(task["task_id"])
        agent_flag = t_dir / "agent_ran.flag"
        agent_script = (
            f"import pathlib, time; "
            f"pathlib.Path({str(agent_flag)!r}).write_text('ran'); "
            f"time.sleep(30)"
        )
        log_file = t_dir / f"{disp['dispatch_id']}.log"
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(t_dir),
            command=[sys.executable, "-c", agent_script],
            log_file=str(log_file),
            timeout_sec=30,
            stall_timeout_sec=30,
            status="starting",
        )
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        spec_path = specs_dir / f"{wrk['worker_id']}.json"
        spec_path.write_text(
            json.dumps(
                {
                    "worker_id": wrk["worker_id"],
                    "dispatch_id": disp["dispatch_id"],
                    "launch_token": disp["launch_token"],
                    "task_id": task["task_id"],
                    "run_id": run["run_id"],
                    "adapter": "generic",
                    "host": "local",
                    "workdir": str(t_dir),
                    "exec_command": [sys.executable, "-c", agent_script],
                    "env": {},
                    "log_file": str(log_file),
                    "result_file": None,
                    "receipt_file": str(t_dir / f"{disp['dispatch_id']}.receipt.json"),
                    "timeout_sec": 30,
                }
            ),
            encoding="utf-8",
        )

        with mock.patch.object(
            MaoStore,
            "claim_worker_running",
            side_effect=sqlite3.OperationalError("database is locked"),
        ):
            rc = run_supervisor(
                state_dir=self.state_dir,
                worker_id=wrk["worker_id"],
                spec_file=spec_path,
            )

        self.assertEqual(rc, 1)
        time.sleep(0.3)
        self.assertFalse(agent_flag.exists(), "Agent must not run when claim_worker_running raises")
        self.assertIn("failed to persist running claim", log_file.read_text(encoding="utf-8"))

    def test_p0_01_lost_claim_aborts_helper_without_exec(self) -> None:
        """If worker is stopped/abandoned concurrently before claim commits, helper exits without exec."""
        run = self.store.create_run(name="P0-01 Lost Claim", run_id="run-p01-lost")
        t_dir, brief = self._brief("p01-lost")
        task = self.store.create_task(
            run["run_id"], "p01-lost", str(brief), task_dir=str(t_dir)
        )
        disp = self.store.create_dispatch(task["task_id"])
        agent_flag = t_dir / "agent_ran_lost.flag"
        agent_script = (
            f"import pathlib, time; "
            f"pathlib.Path({str(agent_flag)!r}).write_text('ran'); "
            f"time.sleep(30)"
        )
        log_file = t_dir / f"{disp['dispatch_id']}.log"
        wrk = self.store.register_worker(
            disp["dispatch_id"],
            adapter="generic",
            workdir=str(t_dir),
            command=[sys.executable, "-c", agent_script],
            log_file=str(log_file),
            timeout_sec=30,
            stall_timeout_sec=30,
            status="starting",
        )
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        spec_path = specs_dir / f"{wrk['worker_id']}.json"
        spec_path.write_text(
            json.dumps(
                {
                    "worker_id": wrk["worker_id"],
                    "dispatch_id": disp["dispatch_id"],
                    "launch_token": disp["launch_token"],
                    "task_id": task["task_id"],
                    "run_id": run["run_id"],
                    "adapter": "generic",
                    "host": "local",
                    "workdir": str(t_dir),
                    "exec_command": [sys.executable, "-c", agent_script],
                    "env": {},
                    "log_file": str(log_file),
                    "result_file": None,
                    "receipt_file": str(t_dir / f"{disp['dispatch_id']}.receipt.json"),
                    "timeout_sec": 30,
                }
            ),
            encoding="utf-8",
        )

        orig_claim = MaoStore.claim_worker_running

        def _stop_before_claim(store_self: MaoStore, wid: str, *args, **kwargs):
            store_self.settle_worker_and_dispatch(
                wid,
                "stopped",
                dispatch_status="stopped",
                allowed_from=("starting",),
                termination_reason="stopped_by_coordinator",
                termination_pending=True,
                last_failure="Stopped during startup race",
            )
            return orig_claim(store_self, wid, *args, **kwargs)

        with mock.patch.object(MaoStore, "claim_worker_running", new=_stop_before_claim):
            rc = run_supervisor(
                state_dir=self.state_dir,
                worker_id=wrk["worker_id"],
                spec_file=spec_path,
            )

        self.assertEqual(rc, 0)
        time.sleep(0.3)
        self.assertFalse(agent_flag.exists(), "Agent must not run after losing running claim")
        after = self.store.get_worker(wrk["worker_id"])
        self.assertEqual(after["status"], "stopped")
        self.assertFalse(after["termination_pending"])
        self.assertIsNotNone(after["exit_confirmed_at"])

    def test_p0_01_execvp_failure_through_err_pipe_and_preflight(self) -> None:
        """Both preflight missing binary and post-claim execvp failure settle spawn_failed (exited)."""
        run = self.store.create_run(name="P0-01 Exec Fail", run_id="run-p01-execfail")

        # Subcase 1: Preflight catches missing executable before DB running claim.
        t1_dir, b1 = self._brief("p01-preflight")
        t1 = self.store.create_task(run["run_id"], "p01-preflight", str(b1), task_dir=str(t1_dir))
        res1 = self.wm.start_worker(
            t1["task_id"],
            adapter="generic",
            command_template=["/nonexistent/mao-missing-bin-xyz"],
            wait=True,
        )
        self.assertEqual(res1["worker"]["status"], "exited")
        self.assertEqual(res1["worker"]["termination_reason"], "spawn_failed")
        self.assertEqual(res1["worker"]["exit_code"], 127)
        self.assertEqual(res1["liveness"], "exited")
        self.assertIsNotNone(res1["worker"]["exit_confirmed_at"])

        # Subcase 2: Post-claim os.execvp failure reported across FD_CLOEXEC err_r pipe.
        t2_dir, b2 = self._brief("p01-errpipe")
        t2 = self.store.create_task(run["run_id"], "p01-errpipe", str(b2), task_dir=str(t2_dir))
        d2 = self.store.create_dispatch(t2["task_id"])
        log2 = t2_dir / f"{d2['dispatch_id']}.log"
        w2 = self.store.register_worker(
            d2["dispatch_id"],
            adapter="generic",
            workdir=str(t2_dir),
            command=["/nonexistent/mao-exec-errpipe-xyz"],
            log_file=str(log2),
            timeout_sec=10,
            stall_timeout_sec=10,
            status="starting",
        )
        specs_dir = self.state_dir / "specs"
        specs_dir.mkdir(parents=True, exist_ok=True)
        spec2 = specs_dir / f"{w2['worker_id']}.json"
        spec2.write_text(
            json.dumps(
                {
                    "worker_id": w2["worker_id"],
                    "dispatch_id": d2["dispatch_id"],
                    "launch_token": d2["launch_token"],
                    "task_id": t2["task_id"],
                    "run_id": run["run_id"],
                    "adapter": "generic",
                    "host": "local",
                    "workdir": str(t2_dir),
                    "exec_command": ["/nonexistent/mao-exec-errpipe-xyz"],
                    "env": {},
                    "log_file": str(log2),
                    "result_file": None,
                    "receipt_file": str(t2_dir / f"{d2['dispatch_id']}.receipt.json"),
                    "timeout_sec": 10,
                }
            ),
            encoding="utf-8",
        )
        with mock.patch("mao._supervisor._preflight_exec_target", return_value=None):
            rc2 = run_supervisor(
                state_dir=self.state_dir,
                worker_id=w2["worker_id"],
                spec_file=spec2,
            )
        self.assertEqual(rc2, 1)
        ref2 = self.wm.refresh_worker(w2["worker_id"])
        self.assertEqual(ref2["worker"]["status"], "exited")
        self.assertEqual(ref2["worker"]["termination_reason"], "spawn_failed")
        self.assertEqual(ref2["worker"]["exit_code"], 127)
        self.assertEqual(ref2["liveness"], "exited")
        self.assertIsNotNone(ref2["worker"]["exit_confirmed_at"])


class TestP002TerminationObligationAndRetryGuards(_Batch3BaseTest):
    """P0-02: termination_pending, wait_worker PGID wait, Case A/B/C/D, PID-recycling guard."""

    def test_p0_02_case_a_wait_waits_for_sigkill_and_blocks_retry_during_grace(self) -> None:
        """Probe Case A: SIGTERM-ignoring child, timeout=1s; retry blocked in grace, wait_worker waits for SIGKILL."""
        run = self.store.create_run(name="P0-02 Case A", run_id="run-p02-case-a")
        t_dir, brief = self._brief("p02-case-a")
        task = self.store.create_task(
            run["run_id"], "p02-case-a", str(brief), task_dir=str(t_dir)
        )
        pid_file = t_dir / "child_a.pid"
        ignore_term_script = (
            f"import os, pathlib, signal, time; "
            f"signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); "
            f"time.sleep(30)"
        )
        started = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            timeout_sec=1,
            command_template=[sys.executable, "-c", ignore_term_script],
            wait=False,
        )
        wid = started["worker"]["worker_id"]
        child_pid = int(_wait_for_file(pid_file, timeout_sec=5.0))
        self._extra_pids_to_kill.append(child_pid)

        # Wait until supervisor marks timed_out (entering the 2s SIGTERM grace period).
        deadline = time.monotonic() + 5.0
        w_grace = self.store.get_worker(wid)
        while time.monotonic() < deadline:
            w_grace = self.store.get_worker(wid)
            if w_grace["status"] == "timed_out":
                break
            time.sleep(0.03)
        self.assertEqual(w_grace["status"], "timed_out")
        self.assertTrue(
            w_grace["termination_pending"],
            "termination_pending must be True while SIGTERM grace is active",
        )
        self.assertIsNone(w_grace["exit_confirmed_at"])
        self.assertTrue(is_pid_alive(child_pid), "Child should still be alive during 2s grace")

        # During grace, BOTH create_dispatch AND start_worker MUST be blocked even WITH override!
        with self.assertRaises(ConflictError) as ctx_d:
            self.store.create_dispatch(task["task_id"], override_prior_worker=True)
        self.assertEqual(ctx_d.exception.details.get("reason"), "termination_pending")

        with self.assertRaises(ConflictError) as ctx_w:
            self.wm.start_worker(
                task["task_id"],
                adapter="generic",
                command_template=[sys.executable, "-c", "pass"],
                override_prior_worker=True,
                wait=False,
            )
        self.assertEqual(ctx_w.exception.details.get("reason"), "termination_pending")

        # release_worker and complete_run(force=True) are also blocked while termination_pending=True.
        with self.assertRaises(ConflictError):
            self.store.release_worker(wid)
        with self.assertRaises(ConflictError):
            self.store.complete_run(run["run_id"], force=True)

        # wait_worker MUST wait through the 2s grace until SIGKILL finishes and child_pid is dead!
        waited = self.wm.wait_worker(wid, timeout_sec=10)
        self.assertTrue(waited["settled"])
        self.assertTrue(waited["process_exited"])
        self.assertFalse(waited["termination_pending"])
        self.assertEqual(waited["liveness"], "exited")
        self.assertFalse(waited["wait_timed_out"])
        self.assertIsNotNone(waited["worker"]["exit_confirmed_at"])
        self.assertFalse(is_pid_alive(child_pid), "Old child PID must be dead when wait_worker returns")
        self.assertFalse(is_pgid_alive(child_pid), "Old child PGID must be dead when wait_worker returns")

        # After physical exit is confirmed, normal retry succeeds without override.
        retry = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "print('retry-clean')"],
            wait=True,
        )
        self.assertTrue(retry["settled"])
        self.assertFalse(retry["dispatch"]["prior_worker_override"])

    def test_p0_02_case_b_supervisor_sigkill_during_grace_recovered_by_stop_and_check(
        self,
    ) -> None:
        """Probe Case B: supervisor SIGKILLed mid-grace -> recovered by stop_worker AND by refresh_active_workers."""
        run = self.store.create_run(name="P0-02 Case B", run_id="run-p02-case-b")

        def _spawn_and_kill_supervisor_in_grace(slug: str) -> tuple[dict, dict, int]:
            t_dir, brief = self._brief(slug)
            task = self.store.create_task(
                run["run_id"], slug, str(brief), task_dir=str(t_dir)
            )
            pid_file = t_dir / f"{slug}.pid"
            script = (
                f"import os, pathlib, signal, time; "
                f"signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"pathlib.Path({str(pid_file)!r}).write_text(str(os.getpid())); "
                f"time.sleep(30)"
            )
            started = self.wm.start_worker(
                task["task_id"],
                adapter="generic",
                timeout_sec=1,
                command_template=[sys.executable, "-c", script],
                wait=False,
            )
            wid = started["worker"]["worker_id"]
            child_pid = int(_wait_for_file(pid_file, timeout_sec=5.0))
            self._extra_pids_to_kill.append(child_pid)

            deadline = time.monotonic() + 5.0
            w_cur = self.store.get_worker(wid)
            while time.monotonic() < deadline:
                w_cur = self.store.get_worker(wid)
                if w_cur["status"] == "timed_out":
                    break
                time.sleep(0.02)
            self.assertEqual(w_cur["status"], "timed_out")
            self.assertTrue(w_cur["termination_pending"])
            sup_pid = w_cur["supervisor_pid"]
            self.assertIsNotNone(sup_pid)
            os.kill(sup_pid, signal.SIGKILL)
            # Reap supervisor handle in WorkerManager so macOS doesn't keep a zombie.
            reap_deadline = time.monotonic() + 2.0
            while time.monotonic() < reap_deadline:
                self.wm._reap_finished_supervisors()
                if not is_pid_alive(sup_pid):
                    break
                time.sleep(0.02)
            self.assertFalse(is_pid_alive(sup_pid))
            self.assertTrue(is_pid_alive(child_pid))
            return task, w_cur, child_pid

        # Subcase B1: Idempotent stop_worker finishes killing live timed_out survivor without clobbering status.
        task1, w1, cpid1 = _spawn_and_kill_supervisor_in_grace("p02-b1")
        refresh_ids = [w["worker_id"] for w in self.store.list_workers_needing_refresh(run_id=run["run_id"])]
        self.assertIn(w1["worker_id"], refresh_ids)

        msgs_before = len(self.store.list_messages(run_id=run["run_id"]))
        stopped = self.wm.stop_worker(w1["worker_id"], reason="Finish timed_out cleanup")
        self.assertEqual(stopped["status"], "timed_out", "stop_worker must preserve timed_out status")
        self.assertFalse(stopped["termination_pending"])
        self.assertIsNotNone(stopped["exit_confirmed_at"])
        self.assertFalse(is_pid_alive(cpid1), "Idempotent stop_worker must kill live timed_out survivor")
        self.assertEqual(
            len(self.store.list_messages(run_id=run["run_id"])),
            msgs_before,
            "Idempotent stop_worker on timed_out must emit zero duplicate messages",
        )

        # Subcase B2: refresh_active_workers (used by `mao check`) finishes killing survivor and clears flag.
        task2, w2, cpid2 = _spawn_and_kill_supervisor_in_grace("p02-b2")
        self.wm.refresh_active_workers(run_id=run["run_id"])
        w2_after = self.store.get_worker(w2["worker_id"])
        self.assertEqual(w2_after["status"], "timed_out")
        self.assertFalse(w2_after["termination_pending"])
        self.assertIsNotNone(w2_after["exit_confirmed_at"])
        self.assertFalse(is_pid_alive(cpid2), "refresh_active_workers must kill stranded timed_out survivor")

        # Retry on task2 now succeeds without override.
        retry2 = self.wm.start_worker(
            task2["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "pass"],
            wait=True,
        )
        self.assertTrue(retry2["settled"])

    def test_p0_02_pid_recycling_guard_prevents_signalling_wrong_process(self) -> None:
        """Mismatched process_start_token prevents stop_worker/terminate_process_group from killing a recycled PID."""
        run = self.store.create_run(name="P0-02 Recycle Guard", run_id="run-p02-recycle")
        t_dir, brief = self._brief("p02-recycle")
        task = self.store.create_task(
            run["run_id"], "p02-recycle", str(brief), task_dir=str(t_dir)
        )
        disp = self.store.create_dispatch(task["task_id"])

        unrelated = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self._extra_pids_to_kill.append(unrelated.pid)
        try:
            real_token = get_process_start_token(unrelated.pid)
            self.assertIsNotNone(real_token)
            wrong_token = f"{real_token}-mismatched-earlier-incarnation"

            wrk = self.store.register_worker(
                disp["dispatch_id"],
                adapter="generic",
                workdir=str(t_dir),
                command=["/bin/true"],
                log_file=str(t_dir / "recycle.log"),
                pid=unrelated.pid,
                pgid=unrelated.pid,
                status="timed_out",
                termination_pending=True,
                process_start_token=wrong_token,
            )
            self.store.claim_dispatch_terminal(disp["dispatch_id"], "failed", last_failure="Timed out")

            # Direct terminate_process_group AND stop_worker must NOT signal unrelated.pid!
            terminate_process_group(
                unrelated.pid, unrelated.pid, grace_sec=0.2, expected_start_token=wrong_token
            )
            self.assertTrue(is_pid_alive(unrelated.pid), "Recycled PID must never be signalled")

            res = self.wm.stop_worker(wrk["worker_id"], reason="Attempt kill on recycled PID")
            self.assertTrue(is_pid_alive(unrelated.pid), "stop_worker must not kill mismatched start token")
            self.assertFalse(res["termination_pending"])
        finally:
            terminate_process_group(unrelated.pid, unrelated.pid, grace_sec=0.3, proc=unrelated)
            try:
                unrelated.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass

    def test_p0_02_case_c_remote_ssh_drop_255_and_timeout_124_require_override(self) -> None:
        """Probe Case C: fake ssh exiting 255 or 124 -> unverifiable, blocks retry without override."""
        run = self.store.create_run(name="P0-02 Case C", run_id="run-p02-case-c")
        fake_bin = self.tmp_dir / "fake_ssh_bin"
        fake_bin.mkdir(parents=True, exist_ok=True)
        mode_file = self.tmp_dir / "ssh_exit_code.txt"
        fake_ssh = fake_bin / "ssh"
        fake_ssh.write_text(
            "#!/bin/sh\n"
            f"rc=$(cat {str(mode_file)!r})\n"
            "exit \"$rc\"\n",
            encoding="utf-8",
        )
        fake_ssh.chmod(fake_ssh.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        patched_path = f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '/usr/bin:/bin')}"

        for slug, bad_rc in (("p02-ssh-255", 255), ("p02-ssh-124", 124)):
            t_dir, brief = self._brief(slug)
            task = self.store.create_task(
                run["run_id"], slug, str(brief), task_dir=str(t_dir), remote=True
            )
            mode_file.write_text(str(bad_rc), encoding="utf-8")
            with mock.patch.dict(os.environ, {"PATH": patched_path}):
                res1 = self.wm.start_worker(
                    task["task_id"],
                    adapter="generic",
                    host="fake-remote",
                    workdir="/remote/work",
                    command_template=["echo", "remote-agent"],
                    wait=True,
                )
            w1 = res1["worker"]
            self.assertEqual(w1["status"], "exited")
            self.assertEqual(w1["exit_code"], bad_rc)
            self.assertIsNone(w1["exit_confirmed_at"])
            self.assertEqual(res1["liveness"], "unverifiable")
            self.assertFalse(res1["process_exited"])

            # Plain release is refused.
            with self.assertRaises(ConflictError):
                self.wm.release_worker(w1["worker_id"])

            # Plain retry is refused (both start_worker and create_dispatch).
            with self.assertRaises(ConflictError) as ctx_s:
                with mock.patch.dict(os.environ, {"PATH": patched_path}):
                    self.wm.start_worker(
                        task["task_id"],
                        adapter="generic",
                        host="fake-remote",
                        workdir="/remote/work",
                        command_template=["echo", "retry"],
                        wait=True,
                    )
            self.assertEqual(ctx_s.exception.details.get("reason"), "prior_worker_not_confirmed_exited")

            with self.assertRaises(ConflictError):
                self.store.create_dispatch(task["task_id"])

            # Audited override succeeds and records prior_worker_override + info message.
            mode_file.write_text("0", encoding="utf-8")
            with mock.patch.dict(os.environ, {"PATH": patched_path}):
                res2 = self.wm.start_worker(
                    task["task_id"],
                    adapter="generic",
                    host="fake-remote",
                    workdir="/remote/work",
                    command_template=["echo", "retry-override"],
                    override_prior_worker=True,
                    wait=True,
                )
            self.assertTrue(res2["settled"])
            self.assertTrue(res2["dispatch"]["prior_worker_override"])
            self.assertEqual(res2["liveness"], "exited")
            self.assertIsNotNone(res2["worker"]["exit_confirmed_at"])

            # Once attempt 1 was explicitly overridden and attempt 2 exited cleanly (rc=0),
            # a 3rd attempt does NOT require re-overriding attempt 1.
            self.store.reopen_task(task["task_id"], notes="Fresh attempt after clean exit")
            with mock.patch.dict(os.environ, {"PATH": patched_path}):
                res3 = self.wm.start_worker(
                    task["task_id"],
                    adapter="generic",
                    host="fake-remote",
                    workdir="/remote/work",
                    command_template=["echo", "attempt-3"],
                    wait=True,
                )
            self.assertTrue(res3["settled"])
            self.assertFalse(res3["dispatch"]["prior_worker_override"])

    def test_p0_02_case_d_abandoned_local_worker_preserves_nokill_and_blocks_retry(
        self,
    ) -> None:
        """Probe Case D: abandoned local worker stays alive, blocks release & retry until exit or override."""
        run = self.store.create_run(name="P0-02 Case D", run_id="run-p02-case-d")
        t1_dir, b1 = self._brief("p02-ab-1")
        t1 = self.store.create_task(run["run_id"], "p02-ab-1", str(b1), task_dir=str(t1_dir))
        pid1_file = t1_dir / "ab1.pid"
        s1 = self.wm.start_worker(
            t1["task_id"],
            adapter="generic",
            timeout_sec=30,
            command_template=[
                sys.executable,
                "-c",
                f"import os, pathlib, time; pathlib.Path({str(pid1_file)!r}).write_text(str(os.getpid())); time.sleep(30)",
            ],
            wait=False,
        )
        w1_id = s1["worker"]["worker_id"]
        c1_pid = int(_wait_for_file(pid1_file, timeout_sec=5.0))
        self._extra_pids_to_kill.append(c1_pid)

        ab = self.wm.abandon_worker(w1_id, reason="Leave running for debug")
        self.assertEqual(ab["worker"]["status"], "abandoned")
        self.assertTrue(is_pid_alive(c1_pid), "abandon must preserve no-kill behavior")

        # stop_worker on an abandoned worker must also preserve no-kill!
        self.wm.stop_worker(w1_id, reason="Late stop on abandoned")
        self.assertTrue(is_pid_alive(c1_pid), "stop_worker must NOT kill an abandoned worker")

        # release_worker must refuse even with force=True while local process is live!
        with self.assertRaises(ConflictError):
            self.wm.release_worker(w1_id, force=True)

        # Retry blocked without override, even after reopen_task!
        self.store.reopen_task(t1["task_id"], notes="Try reopening while abandoned still live")
        with self.assertRaises(ConflictError) as ctx_ab:
            self.wm.start_worker(
                t1["task_id"],
                adapter="generic",
                command_template=[sys.executable, "-c", "pass"],
                wait=True,
            )
        self.assertEqual(ctx_ab.exception.details.get("reason"), "prior_worker_not_confirmed_exited")

        # Retry WITH override succeeds while leaving the abandoned process untouched!
        ov_res = self.wm.start_worker(
            t1["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "print('override-ok')"],
            override_prior_worker=True,
            wait=True,
        )
        self.assertTrue(ov_res["settled"])
        self.assertTrue(ov_res["dispatch"]["prior_worker_override"])
        self.assertTrue(is_pid_alive(c1_pid), "Overriding retry must still not kill abandoned process")

        # Once abandoned process exits externally, a non-overridden retry on another task succeeds directly.
        t2_dir, b2 = self._brief("p02-ab-2")
        t2 = self.store.create_task(run["run_id"], "p02-ab-2", str(b2), task_dir=str(t2_dir))
        pid2_file = t2_dir / "ab2.pid"
        s2 = self.wm.start_worker(
            t2["task_id"],
            adapter="generic",
            timeout_sec=30,
            command_template=[
                sys.executable,
                "-c",
                f"import os, pathlib, time; pathlib.Path({str(pid2_file)!r}).write_text(str(os.getpid())); time.sleep(30)",
            ],
            wait=False,
        )
        w2_id = s2["worker"]["worker_id"]
        c2_pid = int(_wait_for_file(pid2_file, timeout_sec=5.0))
        self._extra_pids_to_kill.append(c2_pid)
        self.wm.abandon_worker(w2_id, reason="Abandon then wait for exit")
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(t2["task_id"])

        terminate_process_group(c2_pid, c2_pid, grace_sec=1.0)
        self.assertFalse(is_pid_alive(c2_pid))
        ok_after_exit = self.wm.start_worker(
            t2["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "print('after-exit')"],
            wait=True,
        )
        self.assertTrue(ok_after_exit["settled"])
        self.assertFalse(ok_after_exit["dispatch"]["prior_worker_override"])
        self.assertIsNotNone(self.store.get_worker(w2_id)["exit_confirmed_at"])


class TestP003PgidLivenessAndGrandchildTermination(_Batch3BaseTest):
    """P0-03: PGID grandchild tracking, SIGKILL escalation after leader exit, remote fallback, Linux /proc."""

    def test_p0_03_local_wrapper_exits_on_sigterm_grandchild_killed_by_sigkill(self) -> None:
        """Both stop_worker and supervisor hard timeout must escalate to SIGKILL for PGID grandchildren."""
        run = self.store.create_run(name="P0-03 Local PGID", run_id="run-p03-local")

        def _wrapper_code(leader_file: Path, gc_file: Path) -> str:
            return textwrap.dedent(
                f"""
                import os, pathlib, signal, subprocess, sys, time
                gc_script = (
                    "import os, pathlib, signal, time; "
                    "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                    "pathlib.Path({str(gc_file)!r}).write_text(str(os.getpid())); "
                    "time.sleep(30)"
                )
                gc = subprocess.Popen(
                    [sys.executable, "-c", gc_script],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                pathlib.Path({str(leader_file)!r}).write_text(str(os.getpid()))
                def _exit_fast(_signum, _frame):
                    os._exit(0)
                signal.signal(signal.SIGTERM, _exit_fast)
                time.sleep(30)
                """
            ).strip()

        # Subcase 1: stop_worker escalates to SIGKILL when leader exits on SIGTERM leaving grandchild alive.
        t1_dir, b1 = self._brief("p03-stop-gc")
        t1 = self.store.create_task(run["run_id"], "p03-stop-gc", str(b1), task_dir=str(t1_dir))
        l1_file, gc1_file = t1_dir / "l1.pid", t1_dir / "gc1.pid"
        s1 = self.wm.start_worker(
            t1["task_id"],
            adapter="generic",
            timeout_sec=30,
            command_template=[sys.executable, "-c", _wrapper_code(l1_file, gc1_file)],
            wait=False,
        )
        l1_pid = int(_wait_for_file(l1_file, timeout_sec=5.0))
        gc1_pid = int(_wait_for_file(gc1_file, timeout_sec=5.0))
        self._extra_pids_to_kill.extend([l1_pid, gc1_pid])

        stopped = self.wm.stop_worker(s1["worker"]["worker_id"], reason="Stop with grandchild")
        self.assertEqual(stopped["status"], "stopped")
        self.assertFalse(stopped["termination_pending"])
        self.assertIsNotNone(stopped["exit_confirmed_at"])
        self.assertFalse(is_pid_alive(l1_pid), "Leader must be dead")
        self.assertFalse(is_pid_alive(gc1_pid), "SIGTERM-ignoring grandchild in PGID must be SIGKILLed")
        self.assertFalse(is_pgid_alive(l1_pid), "Entire PGID must be dead")

        # Subcase 2: Supervisor hard timeout escalates to SIGKILL even after leader exits on SIGTERM.
        t2_dir, b2 = self._brief("p03-timeout-gc")
        t2 = self.store.create_task(run["run_id"], "p03-timeout-gc", str(b2), task_dir=str(t2_dir))
        l2_file, gc2_file = t2_dir / "l2.pid", t2_dir / "gc2.pid"
        s2 = self.wm.start_worker(
            t2["task_id"],
            adapter="generic",
            timeout_sec=1,
            command_template=[sys.executable, "-c", _wrapper_code(l2_file, gc2_file)],
            wait=False,
        )
        l2_pid = int(_wait_for_file(l2_file, timeout_sec=5.0))
        gc2_pid = int(_wait_for_file(gc2_file, timeout_sec=5.0))
        self._extra_pids_to_kill.extend([l2_pid, gc2_pid])

        waited2 = self.wm.wait_worker(s2["worker"]["worker_id"], timeout_sec=10)
        self.assertTrue(waited2["settled"])
        self.assertTrue(waited2["process_exited"])
        self.assertFalse(waited2["termination_pending"])
        self.assertEqual(waited2["worker"]["status"], "timed_out")
        self.assertFalse(is_pid_alive(l2_pid))
        self.assertFalse(is_pid_alive(gc2_pid), "Timeout must SIGKILL grandchild after leader exits")
        self.assertFalse(is_pgid_alive(l2_pid))

    def test_p0_03_surviving_pgid_grandchild_after_normal_leader_exit_blocks_release_and_retry(
        self,
    ) -> None:
        """Normal leader exit with surviving PGID grandchild reports liveness='live' and blocks release/retry."""
        run = self.store.create_run(name="P0-03 Normal Exit GC", run_id="run-p03-norm-gc")
        t_dir, brief = self._brief("p03-norm-gc")
        task = self.store.create_task(
            run["run_id"], "p03-norm-gc", str(brief), task_dir=str(t_dir)
        )
        gc_file = t_dir / "norm_gc.pid"
        spawn_and_exit_script = textwrap.dedent(
            f"""
            import os, pathlib, subprocess, sys
            gc_script = (
                "import os, pathlib, time; "
                "pathlib.Path({str(gc_file)!r}).write_text(str(os.getpid())); "
                "time.sleep(30)"
            )
            subprocess.Popen(
                [sys.executable, "-c", gc_script],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            """
        ).strip()
        started = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            timeout_sec=30,
            command_template=[sys.executable, "-c", spawn_and_exit_script],
            wait=False,
        )
        wid = started["worker"]["worker_id"]
        gc_pid = int(_wait_for_file(gc_file, timeout_sec=5.0))
        self._extra_pids_to_kill.append(gc_pid)

        # Wait until leader exits normally and supervisor marks status='exited'.
        deadline = time.monotonic() + 5.0
        w_cur = self.store.get_worker(wid)
        while time.monotonic() < deadline:
            w_cur = self.store.get_worker(wid)
            if w_cur["status"] == "exited":
                break
            time.sleep(0.03)
        self.assertEqual(w_cur["status"], "exited")
        self.assertEqual(w_cur["exit_code"], 0)
        self.assertIsNone(
            w_cur["exit_confirmed_at"],
            "exit_confirmed_at must remain NULL while PGID grandchild is still alive",
        )

        ref = self.wm.refresh_worker(wid)
        self.assertFalse(ref["pid_alive"])
        self.assertTrue(ref["pgid_alive"])
        self.assertEqual(ref["liveness"], "live")
        self.assertFalse(ref["process_exited"])
        self.assertEqual(ref["next_action"], ["mao", "worker", "status", wid])

        # Both release(force=True) and create_dispatch must be blocked!
        with self.assertRaises(ConflictError):
            self.wm.release_worker(wid, force=True)
        with self.assertRaises(ConflictError) as ctx_disp:
            self.store.create_dispatch(task["task_id"])
        self.assertEqual(ctx_disp.exception.details.get("reason"), "prior_worker_not_confirmed_exited")

        # stop_worker cleans up the lingering PGID grandchild and confirms exit.
        self.wm.stop_worker(wid, reason="Clean lingering grandchild")
        self.assertFalse(is_pid_alive(gc_pid))
        ref_after = self.wm.refresh_worker(wid)
        self.assertFalse(ref_after["pgid_alive"])
        self.assertEqual(ref_after["liveness"], "exited")
        self.assertTrue(ref_after["process_exited"])
        self.assertIsNotNone(ref_after["worker"]["exit_confirmed_at"])
        rel = self.wm.release_worker(wid)
        self.assertEqual(rel["status"], "released")

    def test_p0_03_remote_python_timeout_fallback_kills_grandchild_when_leader_exits_on_sigterm(
        self,
    ) -> None:
        """Remote Python timeout fallback escalates to SIGKILL on surviving PGID grandchild & exits 137."""
        self.assertNotIn("'", _REMOTE_PYTHON_TIMEOUT_SCRIPT)
        self.assertFalse(
            is_confirmed_remote_exit({"termination_reason": "normal_exit", "exit_code": 124})
        )
        self.assertFalse(
            _is_confirmed_remote_exit({"termination_reason": "normal_exit", "exit_code": 124})
        )

        py_only_bin = self.tmp_dir / "py_only_bin"
        py_only_bin.mkdir(parents=True, exist_ok=True)
        os.symlink(sys.executable, py_only_bin / "python3")

        gc_file = self.tmp_dir / "remote_gc.pid"
        wrapper_script = textwrap.dedent(
            f"""
            import os, pathlib, signal, subprocess, sys, time
            gc_code = (
                "import os, pathlib, signal, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                "pathlib.Path({str(gc_file)!r}).write_text(str(os.getpid())); "
                "time.sleep(30)"
            )
            subprocess.Popen(
                [sys.executable, "-c", gc_code],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            def _bye(_s, _f):
                os._exit(0)
            signal.signal(signal.SIGTERM, _bye)
            time.sleep(30)
            """
        ).strip()

        ssh_cmd = wrap_ssh_command(
            "fakehost",
            [sys.executable, "-c", wrapper_script],
            workdir=str(self.tmp_dir),
            env={},
            timeout_sec=1,
            env_path=str(py_only_bin),
        )
        remote_shell_script = ssh_cmd[-1]

        # Run the generated remote script locally with PATH restricted to py_only_bin so
        # timeout/gtimeout are absent and _REMOTE_PYTHON_TIMEOUT_SCRIPT executes.
        proc = subprocess.run(
            ["/bin/sh", "-c", remote_shell_script],
            env={"PATH": str(py_only_bin)},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertTrue(gc_file.exists(), "Grandchild should have started before timeout")
        gc_pid = int(gc_file.read_text(encoding="utf-8").strip())
        self._extra_pids_to_kill.append(gc_pid)
        self.assertEqual(
            proc.returncode,
            137,
            f"Expected 137 after SIGKILL escalation, got {proc.returncode}; stderr={proc.stderr!r}",
        )
        self.assertFalse(
            is_pid_alive(gc_pid),
            "Remote Python timeout fallback must SIGKILL surviving PGID grandchild after leader exits",
        )
        self.assertFalse(is_pgid_alive(gc_pid))

    def test_p0_03_linux_proc_stat_parser_and_pgid_listing_unit(self) -> None:
        """Unit test Linux /proc/<pid>/stat parsing, PGID filtering, and start token extraction."""
        # Process name containing spaces and nested parentheses
        stat_live = (
            "123 (python3 (worker 1)) S 1 500 500 0 -1 4194304 "
            "1 0 0 0 10 20 0 0 20 0 1 0 987654 1000 10"
        )
        parsed = _parse_proc_stat(stat_live)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["state"], "S")
        self.assertEqual(parsed["pgrp"], 500)
        self.assertEqual(parsed["starttime"], "987654")

        stat_zombie = (
            "124 (leader) Z 1 500 500 0 -1 4194304 "
            "1 0 0 0 10 20 0 0 20 0 1 0 987600 1000 10"
        )
        stat_other_pg = (
            "125 (other) S 1 600 600 0 -1 4194304 "
            "1 0 0 0 10 20 0 0 20 0 1 0 987700 1000 10"
        )
        fake_stats = {
            "/proc/123/stat": stat_live,
            "/proc/124/stat": stat_zombie,
            "/proc/125/stat": stat_other_pg,
        }

        orig_read_text = Path.read_text

        def _fake_read_text(path_self: Path, *args, **kwargs) -> str:
            key = str(path_self)
            if key in fake_stats:
                return fake_stats[key]
            if key.startswith("/proc/"):
                raise FileNotFoundError(key)
            return orig_read_text(path_self, *args, **kwargs)

        with mock.patch("mao.models.os.killpg", return_value=None), mock.patch(
            "mao.models.os.path.isdir", side_effect=lambda p: p == "/proc"
        ), mock.patch(
            "mao.models.os.listdir", return_value=["123", "124", "125", "self", "cpuinfo"]
        ), mock.patch.object(Path, "read_text", new=_fake_read_text):
            live_pids = list_live_pgid_pids(500)
            self.assertEqual(live_pids, [123])

        with mock.patch("mao.models.os.path.isdir", side_effect=lambda p: p == "/proc"), mock.patch.object(
            Path, "read_text", new=_fake_read_text
        ):
            tok = get_process_start_token(123)
            self.assertEqual(tok, "linux:987654")
            self.assertIsNone(get_process_start_token(124))  # Zombie returns None


class TestBatch3SchemaV6MigrationsAndCLI(_Batch3BaseTest):
    """Schema v6 migrations (v5->v6, v4->v6, v2->v6) + CLI flags/output."""

    def test_v5_to_v6_migration_backfills_only_confirmed_exits_and_enforces_checks(
        self,
    ) -> None:
        """Migrating a v5 store to v6 preserves data, enforces CHECKs, and leaves ambiguous rows NULL."""
        mig_state = self.tmp_dir / "v5_state"
        mig_state.mkdir(parents=True, exist_ok=True)
        db_path = mig_state / "state.db"

        # Seed a real v6 schema, then downgrade schema metadata & columns to exact v5 layout.
        seed_store = MaoStore(mig_state)
        run = seed_store.create_run(name="V5 Migration", run_id="run-v5-mig")
        now = utc_now_iso()

        # Build an authentic v5 SQLite database by copying schema without the 5 new v6 columns.
        v5_state = self.tmp_dir / "v5_real"
        v5_state.mkdir(parents=True, exist_ok=True)
        v5_db = v5_state / "state.db"
        conn = sqlite3.connect(str(v5_db))
        conn.execute("PRAGMA foreign_keys = OFF")
        src = sqlite3.connect(str(db_path))
        import re as _re

        for row in src.execute(
            "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'"
        ).fetchall():
            obj_type, name, sql = row
            if name == "idx_workers_termination_pending":
                continue
            if obj_type == "table" and name == "workers":
                lines = [
                    ln
                    for ln in sql.splitlines()
                    if "termination_pending" not in ln
                    and "exit_confirmed_at" not in ln
                    and "process_start_token" not in ln
                    and "worktree_claim_id" not in ln
                ]
                sql = _re.sub(r",\s*\n(\s*\))", r"\n\1", "\n".join(lines))
            elif obj_type == "table" and name == "dispatches":
                lines = [
                    ln
                    for ln in sql.splitlines()
                    if "prior_worker_override" not in ln
                ]
                sql = _re.sub(r",\s*\n(\s*\))", r"\n\1", "\n".join(lines))
            conn.execute(sql)
        src.close()

        conn.execute(
            "INSERT INTO runs (run_id, name, objective, status, created_at, updated_at) "
            "VALUES ('run-v5', 'Legacy V5', '', 'active', ?, ?)",
            (now, now),
        )
        cases = [
            # (slug, host, status, exit_code, term_reason, expect_confirmed)
            ("spawn-fail", "local", "exited", 127, "spawn_failed", True),
            ("remote-ok", "gpu1", "exited", 0, "normal_exit", True),
            ("remote-124", "gpu1", "exited", 124, "normal_exit", False),
            ("remote-255", "gpu1", "exited", 255, "normal_exit", False),
            ("sup-crash", "local", "exited", None, "supervisor_crashed", False),
            ("timed-out", "local", "timed_out", -9, "timeout", False),
            ("abandoned", "local", "abandoned", None, "abandoned", False),
        ]
        for slug, host, w_status, rc, reason, _ in cases:
            tid = f"t-{slug}"
            did = f"d-{slug}"
            wid = f"wrk-{did}"
            conn.execute(
                "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
                "verification_status, current_dispatch_id, created_at, updated_at) "
                "VALUES (?, 'run-v5', ?, ?, '/tmp/TASK.md', '/tmp', 'failed', 'unverified', ?, ?, ?)",
                (tid, slug, slug, did, now, now),
            )
            conn.execute(
                "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
                "task_dir, brief_path, status, failure_count, created_at, ended_at) "
                "VALUES (?, ?, 'run-v5', 1, NULL, '', '/tmp', '/tmp/TASK.md', 'failed', 1, ?, ?)",
                (did, tid, now, now),
            )
            conn.execute(
                "INSERT INTO workers (worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
                "allowed_tools_json, disallowed_tools_json, skip_permissions, timeout_sec, stall_timeout_sec, "
                "command_json, log_file, status, exit_code, termination_reason, ended_at, created_at) "
                "VALUES (?, ?, ?, 'run-v5', 'generic', ?, '/tmp', '[]', '[]', 0, 60, 30, '[\"echo\"]', "
                "'/tmp/w.log', ?, ?, ?, ?, ?)",
                (wid, did, tid, host, w_status, rc, reason, now, now),
            )
        conn.execute("PRAGMA user_version = 5")
        conn.commit()
        conn.close()

        upgraded = MaoStore(v5_state)
        chk = sqlite3.connect(str(v5_db))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])

        for slug, _host, _w_status, _rc, _reason, expect_confirmed in cases:
            wid = f"wrk-d-{slug}"
            w = upgraded.get_worker(wid)
            self.assertFalse(w["termination_pending"])
            if expect_confirmed:
                self.assertIsNotNone(w["exit_confirmed_at"], f"{slug} should be backfilled confirmed")
            else:
                self.assertIsNone(w["exit_confirmed_at"], f"{slug} must stay unconfirmed (NULL)")

        # Migrated supervisor_crashed and remote-124 report liveness='unverifiable'.
        for ambig in ("wrk-d-sup-crash", "wrk-d-remote-124", "wrk-d-remote-255"):
            w = upgraded.get_worker(ambig)
            self.assertEqual(
                compute_worker_liveness(w, pid_alive=False, sup_alive=False, pgid_alive=False),
                "unverifiable",
                f"Migrated {ambig} must be unverifiable",
            )

        # CHECK constraints reject invalid termination_pending and prior_worker_override values.
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute("UPDATE workers SET termination_pending = 2 WHERE worker_id = 'wrk-d-spawn-fail'")
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute("UPDATE dispatches SET prior_worker_override = 2 WHERE dispatch_id = 'd-spawn-fail'")
        chk.close()

    def test_cli_override_prior_worker_and_status_list_fields(self) -> None:
        """CLI exposes --override-prior-worker, dispatch show override line, and pgid_alive/process_exited."""
        _, run, _, _ = self._run_cli("run", "create", "--name", "CLI Batch3")
        t_dir, brief = self._brief("cli-b3")
        _, task, _, _ = self._run_cli(
            "task", "create", "--run", run["run_id"], "--slug", "cli-b3", "--brief", str(brief)
        )
        # Seed a supervisor_crashed unverifiable prior worker directly in store.
        d1 = self.store.create_dispatch(task["task_id"])
        w1 = self.store.register_worker(
            d1["dispatch_id"],
            adapter="generic",
            workdir=str(t_dir),
            command=["/bin/true"],
            log_file=str(t_dir / "w1.log"),
            status="starting",
        )
        self.store.settle_worker_and_dispatch(
            w1["worker_id"],
            "exited",
            dispatch_status="failed",
            allowed_from=("starting",),
            termination_reason="supervisor_crashed",
            termination_pending=False,
            exit_confirmed_at=None,
            last_failure="Supervisor crashed",
            increment_failure=True,
        )

        # worker status and worker list report pgid_alive, process_exited, liveness='unverifiable'.
        _, st, _, _ = self._run_cli("worker", "status", w1["worker_id"])
        assert st is not None
        self.assertEqual(st["liveness"], "unverifiable")
        self.assertFalse(st["pgid_alive"])
        self.assertFalse(st["process_exited"])

        _, wlist, _, _ = self._run_cli("worker", "list", "--run", run["run_id"])
        assert wlist is not None
        self.assertEqual(len(wlist["workers"]), 1)
        self.assertEqual(wlist["workers"][0]["liveness"], "unverifiable")
        self.assertFalse(wlist["workers"][0]["pgid_alive"])

        # dispatch create WITHOUT --override-prior-worker fails with ConflictError.
        rc_fail, err_obj, _, _ = self._run_cli(
            "dispatch", "create", "--task", task["task_id"], expect_ok=False
        )
        self.assertNotEqual(rc_fail, 0)
        assert err_obj is not None
        self.assertEqual(
            err_obj["error"]["details"].get("reason"), "prior_worker_not_confirmed_exited"
        )

        # worker start WITH --override-prior-worker succeeds.
        _, started, _, _ = self._run_cli(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--override-prior-worker",
            "--wait",
            "--",
            sys.executable,
            "-c",
            "print('cli-override-ok')",
        )
        assert started is not None
        self.assertTrue(started["settled"])
        self.assertTrue(started["process_exited"])
        self.assertTrue(started["dispatch"]["prior_worker_override"])

        # Human output of `dispatch show` mentions Prior Worker Override: YES.
        proc_human = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--state-dir",
                str(self.state_dir),
                "dispatch",
                "show",
                started["dispatch"]["dispatch_id"],
            ],
            cwd=str(self.tmp_dir),
            env=_clean_env(),
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc_human.returncode, 0, proc_human.stderr)
        self.assertIn("Prior Worker Override: YES", proc_human.stdout)

    def _run_cli_for_state(
        self,
        state_dir: Path,
        *args: str,
        expect_ok: bool = True,
    ) -> tuple[int, dict | None, str, str]:
        cmd = [
            sys.executable,
            "-m",
            "mao",
            "--json",
            "--state-dir",
            str(state_dir),
            *args,
        ]
        proc = subprocess.run(
            cmd,
            cwd=str(self.tmp_dir),
            env=_clean_env(),
            capture_output=True,
            text=True,
            timeout=20,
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

    def _build_legacy_shape_db(
        self,
        target_dir: Path,
        *,
        user_version: int,
        include_v5_cols: bool,
        wal_mode: bool = False,
        include_active_index: bool = True,
    ) -> Path:
        """Build a genuine v4 or v5/bricked-v6 SQLite DB (missing v6 columns & termination index)."""
        import re as _re

        target_dir.mkdir(parents=True, exist_ok=True)
        db_path = target_dir / "state.db"

        # Derive exact DDL from a fresh v6 DB and strip v6 (and optionally v5) columns/indexes.
        seed_dir = self.tmp_dir / f"_seed_{target_dir.name}"
        MaoStore(seed_dir)
        src = sqlite3.connect(str(seed_dir / "state.db"))
        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = OFF")
        if wal_mode:
            conn.execute("PRAGMA journal_mode = WAL")

        for obj_type, name, sql in src.execute(
            "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'"
        ).fetchall():
            if name == "idx_workers_termination_pending":
                continue
            if not include_active_index and name == "idx_workers_one_active_per_task":
                continue
            if obj_type == "table" and name == "workers":
                lines = [
                    ln
                    for ln in sql.splitlines()
                    if "termination_pending" not in ln
                    and "exit_confirmed_at" not in ln
                    and "process_start_token" not in ln
                    and "worktree_claim_id" not in ln
                ]
                sql = _re.sub(r",\s*\n(\s*\))", r"\n\1", "\n".join(lines))
            elif obj_type == "table" and name == "dispatches":
                drop_tokens = ["prior_worker_override"]
                if not include_v5_cols:
                    drop_tokens.extend(["launch_token", "upstream_dispatches_json"])
                lines = [
                    ln
                    for ln in sql.splitlines()
                    if not any(tok in ln for tok in drop_tokens)
                ]
                sql = _re.sub(r",\s*\n(\s*\))", r"\n\1", "\n".join(lines))
            conn.execute(sql)
        src.close()

        conn.execute(f"PRAGMA user_version = {user_version}")
        conn.commit()
        conn.close()
        return db_path

    def test_schema_spec_matches_fresh_database_and_guards_version_mismatch(self) -> None:
        """_REQUIRED_* metadata matches fresh DB 1-to-1 and version divergence fails closed."""
        fresh_dir = self.tmp_dir / "fresh_spec_check"
        MaoStore(fresh_dir)
        conn = sqlite3.connect(str(fresh_dir / "state.db"))
        conn.row_factory = sqlite3.Row
        try:
            gaps = _inspect_schema_gaps_conn(conn)
            self.assertTrue(gaps["is_complete"], gaps)
            actual_tables = {
                r["name"]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            self.assertEqual(actual_tables, set(_REQUIRED_TABLE_COLUMNS))
            for table, expected_cols in _REQUIRED_TABLE_COLUMNS.items():
                actual_cols = {
                    r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()
                }
                self.assertEqual(actual_cols, expected_cols, f"Column mismatch on {table}")
            actual_indexes = {
                r["name"]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            self.assertEqual(actual_indexes, set(_REQUIRED_INDEXES))
        finally:
            conn.close()

        # Simulated models.SCHEMA_VERSION bump ahead of mao.db must fail closed without bumping user_version.
        v5_dir = self.tmp_dir / "version_mismatch_v5"
        v5_db = self._build_legacy_shape_db(v5_dir, user_version=5, include_v5_cols=True)
        with mock.patch("mao.db.SCHEMA_VERSION", SCHEMA_VERSION + 1):
            with self.assertRaises(MaoError) as ctx:
                MaoStore(v5_dir)
            self.assertIn("schema version mismatch", ctx.exception.message.lower())
        chk = sqlite3.connect(str(v5_db))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], 5)
        chk.close()

    def test_bricked_v6_missing_columns_migrates_in_place_idempotently(self) -> None:
        """A WAL DB with PRAGMA user_version=6 but missing v6 columns/index repairs in place with zero data loss."""
        bricked_dir = self.tmp_dir / "bricked_v6_wal"
        db_path = self._build_legacy_shape_db(
            bricked_dir, user_version=6, include_v5_cols=True, wal_mode=True
        )
        now = utc_now_iso()
        upstream_snap = json.dumps({"t-up": "d-up-1"})

        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "INSERT INTO runs (run_id, name, objective, status, metadata_json, created_at, updated_at) "
            "VALUES ('run-b6', 'Bricked V6', 'Verify repair', 'active', '{\"k\":\"v\"}', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
            "verification_status, current_dispatch_id, created_at, updated_at) "
            "VALUES ('t-up', 'run-b6', 'up', 'Upstream', '/tmp/up/TASK.md', '/tmp/up', "
            "'completed', 'verified', 'd-up-1', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
            "verification_status, current_dispatch_id, created_at, updated_at) "
            "VALUES ('t-sf', 'run-b6', 'sf', 'SpawnFail', '/tmp/sf/TASK.md', '/tmp/sf', "
            "'failed', 'unverified', 'd-sf-1', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
            "verification_status, current_dispatch_id, created_at, updated_at) "
            "VALUES ('t-rem', 'run-b6', 'rem', 'Remote', '/tmp/rem/TASK.md', '/tmp/rem', "
            "'failed', 'unverified', 'd-rem-1', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
            "verification_status, current_dispatch_id, created_at, updated_at) "
            "VALUES ('t-amb', 'run-b6', 'amb', 'Ambiguous', '/tmp/amb/TASK.md', '/tmp/amb', "
            "'failed', 'unverified', 'd-amb-1', ?, ?)",
            (now, now),
        )
        conn.execute("INSERT INTO task_dependencies VALUES ('t-rem', 't-up')")
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, created_at, started_at, ended_at, "
            "launch_token, upstream_dispatches_json) "
            "VALUES ('d-up-1', 't-up', 'run-b6', 1, NULL, 'init', '/tmp/up', '/tmp/up/TASK.md', "
            "'completed', 0, ?, ?, ?, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', NULL)",
            (now, now, now),
        )
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, created_at, started_at, ended_at, "
            "launch_token, upstream_dispatches_json) "
            "VALUES ('d-sf-1', 't-sf', 'run-b6', 1, NULL, '', '/tmp/sf', '/tmp/sf/TASK.md', "
            "'failed', 1, ?, NULL, ?, 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', NULL)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, created_at, started_at, ended_at, "
            "launch_token, upstream_dispatches_json) "
            "VALUES ('d-rem-1', 't-rem', 'run-b6', 1, NULL, '', '/tmp/rem', '/tmp/rem/TASK.md', "
            "'unverified', 1, ?, ?, ?, 'cccccccccccccccccccccccccccccccc', ?)",
            (now, now, now, upstream_snap),
        )
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, created_at, started_at, ended_at, "
            "launch_token, upstream_dispatches_json) "
            "VALUES ('d-amb-1', 't-amb', 'run-b6', 1, NULL, '', '/tmp/amb', '/tmp/amb/TASK.md', "
            "'failed', 1, ?, NULL, ?, 'dddddddddddddddddddddddddddddddd', NULL)",
            (now, now),
        )
        worker_rows = [
            ("wrk-up", "d-up-1", "t-up", "local", "exited", 0, "normal_exit"),
            ("wrk-sf", "d-sf-1", "t-sf", "local", "exited", 127, "spawn_failed"),
            ("wrk-rem", "d-rem-1", "t-rem", "gpu1", "exited", 0, "normal_exit"),
            ("wrk-amb", "d-amb-1", "t-amb", "local", "exited", None, "supervisor_crashed"),
        ]
        for wid, did, tid, host, status, rc, reason in worker_rows:
            conn.execute(
                "INSERT INTO workers (worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
                "allowed_tools_json, disallowed_tools_json, skip_permissions, timeout_sec, stall_timeout_sec, "
                "command_json, log_file, status, exit_code, termination_reason, ended_at, created_at) "
                "VALUES (?, ?, ?, 'run-b6', 'generic', ?, '/tmp', '[]', '[]', 0, 60, 30, '[\"true\"]', "
                "'/tmp/w.log', ?, ?, ?, ?, ?)",
                (wid, did, tid, host, status, rc, reason, now, now),
            )
        conn.execute(
            "INSERT INTO receipts (receipt_id, dispatch_id, task_id, run_id, outcome, summary, "
            "files_changed_json, remaining_work, verification_status, created_at) "
            "VALUES ('rcpt-up', 'd-up-1', 't-up', 'run-b6', 'succeeded', 'Upstream done', '[\"a.py\"]', '', 'verified', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO messages (message_id, run_id, task_id, dispatch_id, recipient, sender, kind, "
            "subject, body, payload_json, created_at) "
            "VALUES ('msg-up', 'run-b6', 't-up', 'd-up-1', 'coordinator', 'wrk-up', 'worker_done', "
            "'Done', 'All good', '{}', ?)",
            (now,),
        )
        conn.commit()
        conn.close()

        # Pre-repair dry-run accurately reports schema gaps without mutating the DB.
        _, pre_dry, _, _ = self._run_cli_for_state(
            bricked_dir, "db", "recover-upgrade", "--dry-run"
        )
        assert pre_dry is not None
        self.assertEqual(pre_dry["schema_version"], 6)
        self.assertFalse(pre_dry["schema_complete"])
        self.assertTrue(pre_dry["needs_upgrade"])
        self.assertFalse(pre_dry["already_current"])
        self.assertEqual(
            pre_dry["missing_columns"]["workers"],
            ["exit_confirmed_at", "process_start_token", "termination_pending", "worktree_claim_id"],
        )
        self.assertEqual(
            pre_dry["missing_columns"]["dispatches"],
            ["prior_worker_override", "prior_worker_override_json"],
        )
        self.assertEqual(pre_dry["missing_indexes"], ["idx_workers_termination_pending"])

        # Normal CLI commands repair the bricked v6 DB in place and work immediately!
        _, wlist, _, _ = self._run_cli_for_state(bricked_dir, "worker", "list")
        assert wlist is not None
        self.assertEqual(len(wlist["workers"]), 4)

        _, st_amb, _, _ = self._run_cli_for_state(bricked_dir, "worker", "status", "wrk-amb")
        assert st_amb is not None
        self.assertEqual(st_amb["liveness"], "unverifiable")
        self.assertIsNone(st_amb["worker"]["exit_confirmed_at"])
        self.assertFalse(st_amb["worker"]["termination_pending"])

        _, chk_res, _, _ = self._run_cli_for_state(bricked_dir, "check")
        assert chk_res is not None

        _, disp_rem, _, _ = self._run_cli_for_state(bricked_dir, "dispatch", "show", "d-rem-1")
        assert disp_rem is not None
        self.assertEqual(disp_rem["launch_token"], "cccccccccccccccccccccccccccccccc")
        self.assertEqual(disp_rem["upstream_dispatches"], {"t-up": "d-up-1"})
        self.assertFalse(disp_rem["prior_worker_override"])

        # Verify schema completeness, CHECK constraints, backfill semantics, and preserved rows.
        chk = sqlite3.connect(str(db_path))
        chk.row_factory = sqlite3.Row
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertTrue(_inspect_schema_gaps_conn(chk)["is_complete"])
        self.assertEqual(chk.execute(
            "SELECT COUNT(*) FROM workers WHERE worktree_claim_id IS NOT NULL"
        ).fetchone()[0], 0)
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute("UPDATE workers SET termination_pending = 2 WHERE worker_id = 'wrk-sf'")
        with self.assertRaises(sqlite3.IntegrityError):
            chk.execute("UPDATE dispatches SET prior_worker_override = 2 WHERE dispatch_id = 'd-sf-1'")
        chk.close()

        reopened = MaoStore(bricked_dir)
        self.assertEqual(reopened.get_run("run-b6")["metadata"], {"k": "v"})
        self.assertEqual(reopened.get_receipt("d-up-1")["files_changed"], ["a.py"])
        self.assertEqual(len(reopened.list_messages(run_id="run-b6")), 1)
        self.assertEqual(reopened.get_worker("wrk-sf")["exit_confirmed_at"], now)
        self.assertEqual(reopened.get_worker("wrk-rem")["exit_confirmed_at"], now)
        self.assertIsNone(reopened.get_worker("wrk-amb")["exit_confirmed_at"])

        # Re-open is idempotent and dry-run now reports already_current=True.
        _, post_dry, _, _ = self._run_cli_for_state(
            bricked_dir, "db", "recover-upgrade", "--dry-run"
        )
        assert post_dry is not None
        self.assertTrue(post_dry["schema_complete"])
        self.assertFalse(post_dry["needs_upgrade"])
        self.assertTrue(post_dry["already_current"])

    def test_v4_to_v6_migration_adds_all_columns_preserves_rows_and_cli_works(self) -> None:
        """Migrating a v4-shape DB to v6 adds v5+v6 columns & index, preserves all rows, and is idempotent."""
        v4_dir = self.tmp_dir / "v4_to_v6"
        db_path = self._build_legacy_shape_db(
            v4_dir, user_version=4, include_v5_cols=False, wal_mode=True
        )
        now = utc_now_iso()

        conn = sqlite3.connect(str(db_path))
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(
            "INSERT INTO runs (run_id, name, objective, status, metadata_json, created_at, updated_at) "
            "VALUES ('run-v4', 'Legacy V4', 'Upgrade test', 'active', '{}', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
            "verification_status, current_dispatch_id, created_at, updated_at) "
            "VALUES ('t-v4-1', 'run-v4', 'alpha', 'Alpha', '/tmp/a/TASK.md', '/tmp/a', "
            "'completed', 'verified', 'd-v4-1', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks (task_id, run_id, slug, title, brief_path, task_dir, status, "
            "verification_status, current_dispatch_id, created_at, updated_at) "
            "VALUES ('t-v4-2', 'run-v4', 'beta', 'Beta', '/tmp/b/TASK.md', '/tmp/b', "
            "'failed', 'unverified', 'd-v4-2', ?, ?)",
            (now, now),
        )
        conn.execute("INSERT INTO task_dependencies VALUES ('t-v4-2', 't-v4-1')")
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, created_at, started_at, ended_at) "
            "VALUES ('d-v4-1', 't-v4-1', 'run-v4', 1, NULL, 'v4 work', '/tmp/a', '/tmp/a/TASK.md', "
            "'completed', 0, ?, ?, ?)",
            (now, now, now),
        )
        conn.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, last_failure, created_at, started_at, ended_at) "
            "VALUES ('d-v4-2', 't-v4-2', 'run-v4', 1, NULL, '', '/tmp/b', '/tmp/b/TASK.md', "
            "'failed', 1, 'spawn err', ?, NULL, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO workers (worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
            "allowed_tools_json, disallowed_tools_json, skip_permissions, timeout_sec, stall_timeout_sec, "
            "command_json, log_file, status, exit_code, termination_reason, ended_at, created_at) "
            "VALUES ('wrk-v4-1', 'd-v4-1', 't-v4-1', 'run-v4', 'generic', 'gpu-box', '/tmp/a', "
            "'[]', '[]', 0, 60, 30, '[\"true\"]', '/tmp/a.log', 'exited', 0, 'normal_exit', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO workers (worker_id, dispatch_id, task_id, run_id, adapter, host, workdir, "
            "allowed_tools_json, disallowed_tools_json, skip_permissions, timeout_sec, stall_timeout_sec, "
            "command_json, log_file, status, exit_code, termination_reason, ended_at, created_at) "
            "VALUES ('wrk-v4-2', 'd-v4-2', 't-v4-2', 'run-v4', 'generic', 'local', '/tmp/b', "
            "'[]', '[]', 0, 60, 30, '[\"false\"]', '/tmp/b.log', 'exited', 127, 'spawn_failed', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO receipts (receipt_id, dispatch_id, task_id, run_id, outcome, summary, "
            "files_changed_json, remaining_work, verification_status, created_at) "
            "VALUES ('rcpt-v4-1', 'd-v4-1', 't-v4-1', 'run-v4', 'succeeded', 'v4 ok', '[]', '', 'verified', ?)",
            (now,),
        )
        conn.commit()
        conn.close()

        # Open directly via CLI commands -> migrates v4 -> v6 in place.
        _, wlist, _, _ = self._run_cli_for_state(v4_dir, "worker", "list")
        assert wlist is not None
        self.assertEqual(len(wlist["workers"]), 2)

        _, st1, _, _ = self._run_cli_for_state(v4_dir, "worker", "status", "wrk-v4-1")
        assert st1 is not None
        self.assertEqual(st1["liveness"], "exited")

        _, chk_out, _, _ = self._run_cli_for_state(v4_dir, "check", "--run", "run-v4")
        assert chk_out is not None

        chk = sqlite3.connect(str(db_path))
        chk.row_factory = sqlite3.Row
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertTrue(_inspect_schema_gaps_conn(chk)["is_complete"])
        chk.close()

        # Re-open idempotently and verify data + new v6 operations work.
        store = MaoStore(v4_dir)
        d1 = store.get_dispatch("d-v4-1")
        self.assertIsNone(d1["launch_token"])
        self.assertIsNone(d1["upstream_dispatches"])
        self.assertFalse(d1["prior_worker_override"])
        self.assertEqual(store.get_worker("wrk-v4-1")["exit_confirmed_at"], now)
        self.assertEqual(store.get_worker("wrk-v4-2")["exit_confirmed_at"], now)
        self.assertFalse(store.get_worker("wrk-v4-2")["termination_pending"])

        # Retry on spawn_failed migrated task works without needing override because exit_confirmed_at was backfilled.
        d_retry = store.create_dispatch("t-v4-2")
        self.assertEqual(d_retry["attempt"], 2)
        self.assertRegex(d_retry["launch_token"], r"^[0-9a-f]{32}$")
        self.assertEqual(d_retry["upstream_dispatches"], {"t-v4-1": "d-v4-1"})

    def test_v2_to_v6_migration_preserves_rows_and_cli_works(self) -> None:
        """Migrating a genuine v2-shape DB directly to v6 adds all columns/constraints/indexes cleanly."""
        from tests.test_p0_batch1 import _create_legacy_v2_db

        v2_dir = self.tmp_dir / "v2_to_v6"
        db_path = v2_dir / "state.db"
        now = "2026-01-20T10:00:00Z"

        conn = _create_legacy_v2_db(db_path)
        conn.execute(
            "INSERT INTO runs VALUES ('run-v2', 'Legacy V2', 'v2->v6', 'active', '{}', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-v2', 'run-v2', 'v2task', 'V2 Task', '/tmp/TASK.md', '/tmp', "
            "NULL, 'failed', NULL, 'd-v2', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-v2', 't-v2', 'run-v2', 1, NULL, 'v2 change', '/tmp', "
            "'/tmp/TASK.md', 'failed', 1, 'spawn failed', NULL, NULL, ?, NULL, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-v2', 'd-v2', 't-v2', 'run-v2', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/v2.log', NULL, 'exited', 127, 'spawn_failed', 0, NULL, 0, 0, NULL, ?, NULL)",
            (now,),
        )
        conn.commit()
        conn.close()

        _, wlist, _, _ = self._run_cli_for_state(v2_dir, "worker", "list")
        assert wlist is not None
        self.assertEqual(len(wlist["workers"]), 1)
        self.assertEqual(wlist["workers"][0]["worker_id"], "wrk-v2")

        _, chk_res, _, _ = self._run_cli_for_state(v2_dir, "check", "--run", "run-v2")
        assert chk_res is not None

        chk = sqlite3.connect(str(db_path))
        chk.row_factory = sqlite3.Row
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertTrue(_inspect_schema_gaps_conn(chk)["is_complete"])
        chk.close()

        store = MaoStore(v2_dir)
        w = store.get_worker("wrk-v2")
        self.assertEqual(w["created_at"], now)
        self.assertEqual(w["exit_confirmed_at"], now)
        self.assertFalse(w["termination_pending"])
        self.assertEqual(store.get_dispatch("d-v2")["change_summary"], "v2 change")

    def test_bricked_v6_via_db_recover_upgrade_handles_schema_gaps_and_duplicate_conflicts(
        self,
    ) -> None:
        """mao db recover-upgrade repairs bricked v6 DBs both with and without duplicate active workers."""
        now = utc_now_iso()

        # Subtest A: bricked v6 without conflicts -> recover-upgrade repairs cleanly and is idempotent.
        dir_a = self.tmp_dir / "bricked_v6_rec_a"
        self._build_legacy_shape_db(dir_a, user_version=6, include_v5_cols=True, wal_mode=True)
        _, rec_a, _, _ = self._run_cli_for_state(dir_a, "db", "recover-upgrade")
        assert rec_a is not None
        self.assertTrue(rec_a["upgraded"])
        self.assertFalse(rec_a["already_current"])

        _, rec_a2, _, _ = self._run_cli_for_state(dir_a, "db", "recover-upgrade")
        assert rec_a2 is not None
        self.assertFalse(rec_a2["upgraded"])
        self.assertTrue(rec_a2["already_current"])

        # Subtest B: bricked v6 missing v6 columns AND active index WITH duplicate dead 'starting' workers.
        dir_b = self.tmp_dir / "bricked_v6_rec_b"
        db_b = self._build_legacy_shape_db(
            dir_b,
            user_version=6,
            include_v5_cols=True,
            wal_mode=True,
            include_active_index=False,
        )
        cb = sqlite3.connect(str(db_b))
        cb.execute("PRAGMA foreign_keys = ON")
        cb.execute(
            "INSERT INTO runs VALUES ('run-b', 'Bricked Dup', '', 'active', '{}', ?, ?)",
            (now, now),
        )
        cb.execute(
            "INSERT INTO tasks VALUES ('t-b', 'run-b', 'tb', 'TB', '/tmp/TASK.md', '/tmp', NULL, "
            "'dispatched', NULL, 'd-b2', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        cb.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, task_dir, "
            "brief_path, status, failure_count, last_failure, progress_note, progress_updated_at, created_at, "
            "started_at, ended_at, launch_token, upstream_dispatches_json) "
            "VALUES ('d-b1', 't-b', 'run-b', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'stopped', 0, NULL, NULL, NULL, ?, NULL, ?, NULL, NULL)",
            (now, now),
        )
        cb.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, task_dir, "
            "brief_path, status, failure_count, last_failure, progress_note, progress_updated_at, created_at, "
            "started_at, ended_at, launch_token, upstream_dispatches_json) "
            "VALUES ('d-b2', 't-b', 'run-b', 2, 'd-b1', '', '/tmp', '/tmp/TASK.md', "
            "'created', 0, NULL, NULL, NULL, ?, NULL, NULL, NULL, NULL)",
            (now,),
        )
        cb.execute(
            "INSERT INTO workers VALUES ('w-b1', 'd-b1', 't-b', 'run-b', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/1.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL, ?)",
            (now,),
        )
        cb.execute(
            "INSERT INTO workers VALUES ('w-b2', 'd-b2', 't-b', 'run-b', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/2.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL, ?)",
            (now,),
        )
        cb.commit()
        cb.close()

        # Normal open raises actionable ConflictError instead of crashing on missing columns or index.
        with self.assertRaises(ConflictError) as ctx:
            MaoStore(dir_b)
        self.assertIn("db recover-upgrade", ctx.exception.message)

        # db recover-upgrade repairs schema, retires dead duplicate, and restores normal CLI operation.
        _, rec_b, _, _ = self._run_cli_for_state(dir_b, "db", "recover-upgrade")
        assert rec_b is not None
        self.assertTrue(rec_b["upgraded"])
        self.assertEqual([w["worker_id"] for w in rec_b["retired_workers"]], ["w-b1"])
        self.assertEqual([w["worker_id"] for w in rec_b["kept_workers"]], ["w-b2"])

        _, wlist_b, _, _ = self._run_cli_for_state(dir_b, "worker", "list")
        assert wlist_b is not None
        self.assertEqual(len(wlist_b["workers"]), 2)
        store_b = MaoStore(dir_b)
        self.assertEqual(store_b.get_worker("w-b1")["status"], "exited")
        self.assertEqual(store_b.get_worker("w-b2")["status"], "starting")


if __name__ == "__main__":
    unittest.main()
