"""Regression tests for mao P0 fixes Batch 1 (P0-04, A-01, P0-12)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from mao._supervisor import ingest_receipt_file_if_present, terminate_process_group
from mao.db import MaoStore
from mao.errors import ConflictError
from mao.models import MAX_RECEIPT_FILE_BYTES, SCHEMA_VERSION, is_pid_alive
from mao.worker import WorkerManager
from tests.dispatch_fixtures import claim_receipt, freeze_report, generic_launch_kwargs


REPO_ROOT = Path(__file__).resolve().parent.parent


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("MAO_")}
    env["PYTHONPATH"] = str(REPO_ROOT)
    if extra:
        env.update(extra)
    return env


def _run_cli(
    *args: str,
    state_dir: Path | None = None,
    cwd: Path | None = None,
    extra_env: dict[str, str] | None = None,
) -> tuple[int, str, str]:
    cmd = [sys.executable, "-m", "mao"]
    if state_dir is not None:
        cmd.extend(["--state-dir", str(state_dir)])
    cmd.extend(["--json", *args])
    proc = subprocess.run(
        cmd,
        cwd=str(cwd) if cwd is not None else str(REPO_ROOT),
        env=_clean_env(extra_env),
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


class TestP004MalformedReceiptIsolation(unittest.TestCase):
    """P0-04: Invalid UTF-8 / oversized receipts never disable timeout kills or wedge mao check."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-p004-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)
        self._spawned_procs: list[subprocess.Popen] = []
        self._tracked_pids: list[int] = []

    def tearDown(self) -> None:
        for proc in self._spawned_procs:
            if proc.poll() is None:
                try:
                    terminate_process_group(proc.pid, os.getpgid(proc.pid), grace_sec=1.0, proc=proc)
                except OSError:
                    terminate_process_group(proc.pid, None, grace_sec=1.0, proc=proc)
        for pid in self._tracked_pids:
            if is_pid_alive(pid):
                try:
                    pgid = os.getpgid(pid)
                except OSError:
                    pgid = None
                terminate_process_group(pid, pgid if pgid != os.getpgrp() else None, grace_sec=1.0)
        for sup_proc in list(self.wm._spawned_supervisors.values()):
            if sup_proc.poll() is None:
                try:
                    terminate_process_group(
                        sup_proc.pid, os.getpgid(sup_proc.pid), grace_sec=1.0, proc=sup_proc
                    )
                except OSError:
                    pass
        self.wm._reap_finished_supervisors()
        self._tmp.cleanup()

    def _make_task(self, run_id: str, slug: str) -> tuple[dict, Path]:
        task_dir = self.tmp_dir / "tasks" / slug
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text(f"# Brief {slug}\n", encoding="utf-8")
        task = self.store.create_task(run_id, slug, str(brief), task_dir=str(task_dir))
        freeze_report(self.store, task["task_id"], read=True)
        return task, task_dir

    def test_p0_04_invalid_utf8_receipt_hard_timeout_supervisor_path(self) -> None:
        run = self.store.create_run("p004-timeout", "truncated utf8 timeout probe")
        task, _ = self._make_task(run["run_id"], "p04-sup-timeout")

        bad_writer = (
            "import os, pathlib, time; "
            "rf = pathlib.Path(os.environ['MAO_RECEIPT_FILE']); "
            "rf.write_bytes(b'{\"dispatch_id\": \"' + os.environ['MAO_DISPATCH_ID'].encode() "
            "+ b'\", \"summary\": \"\\xe5\\xae'); "
            "time.sleep(60)"
        )
        started = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", bad_writer],
            timeout_sec=1,
            wait=False,
        )
        wid = started["worker"]["worker_id"]
        did = started["dispatch"]["dispatch_id"]
        w_init = self.store.get_worker(wid)
        c_pid = w_init["pid"]
        s_pid = w_init["supervisor_pid"]
        if c_pid:
            self._tracked_pids.append(c_pid)
        if s_pid:
            self._tracked_pids.append(s_pid)

        # Wait for supervisor hard timeout + grace termination
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            cur = self.store.get_worker(wid)
            if cur["status"] == "timed_out" and not is_pid_alive(c_pid):
                break
            time.sleep(0.05)

        w_after = self.store.get_worker(wid)
        d_after = self.store.get_dispatch(did)
        t_after = self.store.get_task(task["task_id"])
        self.assertEqual(w_after["status"], "timed_out")
        self.assertEqual(w_after["termination_reason"], "timeout")
        self.assertEqual(d_after["status"], "unverified")
        self.assertEqual(t_after["status"], "running")
        self.assertFalse(is_pid_alive(c_pid), "Overdue child must be killed despite invalid UTF-8 receipt")

        # Polling / check must not raise UnicodeDecodeError
        self.wm.refresh_active_workers(run_id=run["run_id"])
        ref = self.wm.refresh_worker(wid)
        self.assertEqual(ref["worker"]["status"], "timed_out")
        self.assertFalse(ref["pid_alive"])

        msgs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        subjects = [m["subject"] for m in msgs]
        self.assertIn("Invalid completion receipt file", subjects)
        self.assertIn("Worker timed out", subjects)

    def test_p0_04_invalid_utf8_receipt_orphan_timeout_recovery_and_exception_isolation(self) -> None:
        run = self.store.create_run("p004-orphan", "orphan timeout recovery probe")
        task1, td1 = self._make_task(run["run_id"], "p04-orphan-utf8")

        # Launch a real detached sleeper child with NO live supervisor (simulating supervisor death)
        child1 = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            start_new_session=True,
        )
        self._spawned_procs.append(child1)
        dead_sup = subprocess.Popen([sys.executable, "-c", "pass"])
        dead_sup.wait(timeout=5)

        disp1 = self.store.create_dispatch(task1["task_id"])
        wrk1 = self.store.register_worker(
            disp1["dispatch_id"],
            **generic_launch_kwargs(
                self.store, disp1, [sys.executable, "-c", "import time; time.sleep(60)"],
                timeout_sec=1, stall_timeout_sec=60,
            ),
            pid=child1.pid,
            pgid=os.getpgid(child1.pid),
            supervisor_pid=dead_sup.pid,
            status="running",
        )
        # Backdate started_at so worker is overdue past timeout_sec=1
        self.store.update_worker(wrk1["worker_id"], started_at="2020-01-01T00:00:00Z")

        # Write truncated UTF-8 bytes to receipt file
        rcpt_path = td1 / f"{disp1['dispatch_id']}.receipt.json"
        rcpt_path.write_bytes(
            b'{"dispatch_id": "' + disp1["dispatch_id"].encode("utf-8") + b'", "summary": "\xe5\xae'
        )

        # refresh_active_workers (used by `mao check`) must settle timed_out AND kill child1
        self.wm.refresh_active_workers(run_id=run["run_id"])
        child1.wait(timeout=5)
        self.assertFalse(is_pid_alive(child1.pid))
        w1_after = self.store.get_worker(wrk1["worker_id"])
        self.assertEqual(w1_after["status"], "timed_out")
        self.assertEqual(self.store.get_dispatch(disp1["dispatch_id"])["status"], "unverified")

        # Case 2: Even if ingest_receipt_file_if_present raises an unexpected exception,
        # orphan timeout recovery still settles timed_out and kills the overdue process.
        task2, td2 = self._make_task(run["run_id"], "p04-orphan-boom")
        child2 = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            start_new_session=True,
        )
        self._spawned_procs.append(child2)
        disp2 = self.store.create_dispatch(task2["task_id"])
        wrk2 = self.store.register_worker(
            disp2["dispatch_id"],
            **generic_launch_kwargs(
                self.store, disp2, [sys.executable, "-c", "import time; time.sleep(60)"],
                timeout_sec=1, stall_timeout_sec=60,
            ),
            pid=child2.pid,
            pgid=os.getpgid(child2.pid),
            supervisor_pid=dead_sup.pid,
            status="running",
        )
        self.store.update_worker(wrk2["worker_id"], started_at="2020-01-01T00:00:00Z")

        with mock.patch(
            "mao.worker.ingest_receipt_file_if_present",
            side_effect=RuntimeError("simulated parser crash"),
        ):
            self.wm.refresh_worker(wrk2["worker_id"])
        child2.wait(timeout=5)
        self.assertFalse(is_pid_alive(child2.pid))
        self.assertEqual(self.store.get_worker(wrk2["worker_id"])["status"], "timed_out")

        # Case 3: Already-committed valid receipt is preserved even if corrupt bytes exist on disk
        task3, td3 = self._make_task(run["run_id"], "p04-orphan-existing-rcpt")
        child3 = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            start_new_session=True,
        )
        self._spawned_procs.append(child3)
        disp3 = self.store.create_dispatch(task3["task_id"])
        wrk3 = self.store.register_worker(
            disp3["dispatch_id"],
            **generic_launch_kwargs(
                self.store, disp3, [sys.executable, "-c", "import time; time.sleep(60)"],
                timeout_sec=1, stall_timeout_sec=60,
            ),
            pid=child3.pid,
            pgid=os.getpgid(child3.pid),
            supervisor_pid=dead_sup.pid,
            status="running",
        )
        claim_receipt(self.store, disp3["dispatch_id"], "succeeded", "Already committed cleanly")
        (td3 / f"{disp3['dispatch_id']}.receipt.json").write_bytes(b"\xff\xfe\xfd")
        self.store.update_worker(wrk3["worker_id"], started_at="2020-01-01T00:00:00Z")

        self.wm.refresh_worker(wrk3["worker_id"])
        child3.wait(timeout=5)
        self.assertFalse(is_pid_alive(child3.pid))
        self.assertEqual(self.store.get_worker(wrk3["worker_id"])["status"], "timed_out")
        self.assertEqual(self.store.get_dispatch(disp3["dispatch_id"])["status"], "unverified")
        self.assertEqual(self.store.get_task(task3["task_id"])["status"], "running")

    def test_p0_04_invalid_utf8_receipt_normal_exit_does_not_wedge_check(self) -> None:
        run = self.store.create_run("p004-normal-exit", "normal exit corrupt receipt")
        task, _ = self._make_task(run["run_id"], "p04-normal")

        bad_exit = (
            "import os, pathlib; "
            "pathlib.Path(os.environ['MAO_RECEIPT_FILE']).write_bytes(b'{\"summary\": \"\\xe5\\xae')"
        )
        started = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", bad_exit],
            timeout_sec=10,
            wait=True,
        )
        self.assertFalse(started["settled"])
        self.assertTrue(started["process_exited"])
        self.assertEqual(started["worker"]["status"], "exited")
        self.assertEqual(started["dispatch"]["status"], "unverified")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "running")

        # `mao check` CLI must succeed cleanly (exit 0)
        rc, out, err = _run_cli("check", "--run", run["run_id"], state_dir=self.state_dir)
        self.assertEqual(rc, 0, err)
        parsed = json.loads(out)
        subjects = [m["subject"] for m in parsed["messages"]]
        self.assertIn("Invalid completion receipt file", subjects)

    def test_p0_04_oversized_and_invalid_utf8_receipt_cli_validation_error(self) -> None:
        run = self.store.create_run("p004-ingest", "cli receipt ingest validation")
        task, td = self._make_task(run["run_id"], "p04-ingest")
        disp = self.store.create_dispatch(task["task_id"])

        # 1. Invalid UTF-8 receipt via `mao receipt ingest` -> exit 2 (validation_error)
        bad_utf8 = td / "bad_utf8.receipt.json"
        bad_utf8.write_bytes(
            b'{"dispatch_id": "' + disp["dispatch_id"].encode("utf-8") + b'", "summary": "\xe5\xae'
        )
        rc_utf8, _, err_utf8 = _run_cli(
            "receipt",
            "ingest",
            "--dispatch",
            disp["dispatch_id"],
            "--file",
            str(bad_utf8),
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_utf8, 2, err_utf8)
        err_obj = json.loads(err_utf8)["error"]
        self.assertEqual(err_obj["code"], "validation_error")
        self.assertIn("UTF-8", err_obj["message"])

        # 2. Oversized receipt file (> MAX_RECEIPT_FILE_BYTES) -> rejected in both auto-ingest and CLI
        big_rcpt = td / "oversized.receipt.json"
        padding = "x" * (MAX_RECEIPT_FILE_BYTES + 64)
        big_rcpt.write_text(
            json.dumps(
                {
                    "dispatch_id": disp["dispatch_id"],
                    "outcome": "succeeded",
                    "summary": padding,
                    "files_changed": [],
                    "remaining_work": "",
                }
            ),
            encoding="utf-8",
        )
        ingested = ingest_receipt_file_if_present(
            self.store,
            worker_id=f"wrk-{disp['dispatch_id']}",
            dispatch_id=disp["dispatch_id"],
            task_id=task["task_id"],
            run_id=run["run_id"],
            receipt_file=str(big_rcpt),
        )
        self.assertFalse(ingested)
        escs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        self.assertTrue(
            any(m["payload"].get("reason") == "too_large" for m in escs),
            f"Expected too_large escalation, got {escs}",
        )

        rc_big, _, err_big = _run_cli(
            "receipt",
            "ingest",
            "--dispatch",
            disp["dispatch_id"],
            "--file",
            str(big_rcpt),
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_big, 2, err_big)
        self.assertEqual(json.loads(err_big)["error"]["code"], "validation_error")
        self.assertIn("maximum allowed size", json.loads(err_big)["error"]["message"])

        # 3. Invalid UTF-8 in `--summary-file` via `_read_text_or_file` -> exit 2 (validation_error)
        bad_summary = td / "bad_summary.txt"
        bad_summary.write_bytes(b"partial \xe5\xae")
        rc_sum, _, err_sum = _run_cli(
            "receipt",
            "record",
            "--dispatch",
            disp["dispatch_id"],
            "--outcome",
            "succeeded",
            "--summary-file",
            str(bad_summary),
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_sum, 2, err_sum)
        self.assertEqual(json.loads(err_sum)["error"]["code"], "validation_error")

        # 4. Unexpected exception during supervisor timeout receipt ingestion still terminates child
        task_boom, td_boom = self._make_task(run["run_id"], "p04-sup-boom")
        disp_boom, wrk_boom = self.store.start_dispatch_and_worker(
            task_boom["task_id"],
            build_worker_kwargs=lambda dispatch: generic_launch_kwargs(
                self.store, dispatch, [sys.executable, "-c", "import time; time.sleep(60)"],
                timeout_sec=1, stall_timeout_sec=30,
            ),
        )
        manifest = self.store.get_worker_launch_spec(wrk_boom["worker_id"])
        spec_path = Path(manifest["manifest_file"])
        spec_path.parent.mkdir(parents=True, exist_ok=True)
        spec_path.write_text(json.dumps(manifest), encoding="utf-8")
        from mao._supervisor import run_supervisor

        with mock.patch(
            "mao._supervisor.ingest_receipt_file_if_present",
            side_effect=RuntimeError("simulated supervisor ingest crash"),
        ):
            sup_rc = run_supervisor(self.state_dir, wrk_boom["worker_id"], spec_path)
        self.assertEqual(sup_rc, 0)
        wb_after = self.store.get_worker(wrk_boom["worker_id"])
        self.assertEqual(wb_after["status"], "timed_out")
        self.assertFalse(is_pid_alive(wb_after["pid"]))
        log_text = Path(wb_after["log_file"]).read_text(encoding="utf-8", errors="replace")
        self.assertIn("receipt auto-ingest failed before hard timeout", log_text)


class TestA01SupervisorLogFailure(unittest.TestCase):
    """A-01: Cross-OS SSH default log path, clean mkdir error settlement, and remote '~' preservation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-a01-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)

    def tearDown(self) -> None:
        for sup_proc in list(self.wm._spawned_supervisors.values()):
            if sup_proc.poll() is None:
                try:
                    terminate_process_group(
                        sup_proc.pid, os.getpgid(sup_proc.pid), grace_sec=1.0, proc=sup_proc
                    )
                except OSError:
                    pass
        self.wm._reap_finished_supervisors()
        self._tmp.cleanup()

    def test_a01_supervisor_mkdir_failure_settles_cleanly_with_os_error(self) -> None:
        run = self.store.create_run("a01-mkdir", "mkdir error settlement")
        task_dir = self.tmp_dir / "tasks" / "mkdir-fail"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Brief\n", encoding="utf-8")
        task = self.store.create_task(run["run_id"], "mkdir-fail", str(brief), task_dir=str(task_dir))

        freeze_report(self.store, task["task_id"], read=True)
        # Regular file used as parent dir guarantees OSError on mkdir across macOS and Linux
        file_blocker = self.tmp_dir / "file-not-dir"
        file_blocker.write_text("blocker\n", encoding="utf-8")
        impossible_log = str(file_blocker / "nested" / "worker.log")

        res = self.wm.start_worker(
            task["task_id"],
            adapter="generic",
            log_file=impossible_log,
            command_template=[sys.executable, "-c", "print('never')"],
            timeout_sec=10,
            wait=True,
        )
        self.assertFalse(res["settled"])
        self.assertTrue(res["process_exited"])
        self.assertEqual(res["worker"]["status"], "exited")
        self.assertEqual(res["worker"]["termination_reason"], "spawn_failed")
        self.assertEqual(res["worker"]["exit_code"], 126)
        self.assertEqual(res["dispatch"]["status"], "unverified")
        last_failure = res["dispatch"]["last_failure"] or ""
        self.assertIn("Refused unsafe or unopenable log file", last_failure)
        self.assertIn(impossible_log, last_failure)
        self.assertNotIn("Supervisor exited with code 1", last_failure)

        escs = self.store.list_messages(run_id=run["run_id"], kinds=["escalation"])
        self.assertTrue(
            any(
                m["subject"] == "Worker failed to start"
                and m["payload"].get("errno") is not None
                and impossible_log in m["body"]
                for m in escs
            ),
            f"Expected clean spawn_failed escalation with real errno, got {escs}",
        )

if __name__ == "__main__":
    unittest.main()
