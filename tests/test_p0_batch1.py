"""Regression tests for mao P0 fixes Batch 1 (P0-04, A-01, P0-12)."""

from __future__ import annotations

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

from mao._supervisor import ingest_receipt_file_if_present, terminate_process_group
from mao.db import MaoStore
from mao.errors import ConflictError, ValidationError
from mao.models import MAX_RECEIPT_FILE_BYTES, SCHEMA_VERSION, is_pid_alive, utc_now_iso
from mao.worker import WorkerManager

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
        self.assertEqual(d_after["status"], "failed")
        self.assertEqual(t_after["status"], "failed")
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
            adapter="generic",
            workdir=str(td1),
            command=[sys.executable, "-c", "import time; time.sleep(60)"],
            log_file=str(td1 / f"{disp1['dispatch_id']}.log"),
            timeout_sec=1,
            stall_timeout_sec=60,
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
        self.assertEqual(self.store.get_dispatch(disp1["dispatch_id"])["status"], "failed")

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
            adapter="generic",
            workdir=str(td2),
            command=[sys.executable, "-c", "import time; time.sleep(60)"],
            log_file=str(td2 / f"{disp2['dispatch_id']}.log"),
            timeout_sec=1,
            stall_timeout_sec=60,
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
            adapter="generic",
            workdir=str(td3),
            command=[sys.executable, "-c", "import time; time.sleep(60)"],
            log_file=str(td3 / f"{disp3['dispatch_id']}.log"),
            timeout_sec=1,
            stall_timeout_sec=60,
            pid=child3.pid,
            pgid=os.getpgid(child3.pid),
            supervisor_pid=dead_sup.pid,
            status="running",
        )
        self.store.record_receipt(disp3["dispatch_id"], "succeeded", "Already committed cleanly")
        (td3 / f"{disp3['dispatch_id']}.receipt.json").write_bytes(b"\xff\xfe\xfd")
        self.store.update_worker(wrk3["worker_id"], started_at="2020-01-01T00:00:00Z")

        self.wm.refresh_worker(wrk3["worker_id"])
        child3.wait(timeout=5)
        self.assertFalse(is_pid_alive(child3.pid))
        self.assertEqual(self.store.get_worker(wrk3["worker_id"])["status"], "timed_out")
        self.assertEqual(self.store.get_dispatch(disp3["dispatch_id"])["status"], "completed")
        self.assertEqual(self.store.get_task(task3["task_id"])["status"], "completed")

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
        self.assertTrue(started["settled"])
        self.assertEqual(started["worker"]["status"], "exited")
        self.assertEqual(started["dispatch"]["status"], "unverified")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "failed")

        # `mao check` CLI must succeed cleanly (exit 0)
        rc, out, err = _run_cli("check", "--run", run["run_id"], state_dir=self.state_dir)
        self.assertEqual(rc, 0, err)
        parsed = json.loads(out)
        subjects = [m["subject"] for m in parsed["messages"]]
        self.assertIn("Invalid completion receipt file", subjects)
        self.assertIn("Worker exited without completion receipt (unverified)", subjects)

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
            build_worker_kwargs=lambda d: {
                "adapter": "generic",
                "host": "local",
                "workdir": str(td_boom),
                "command": [sys.executable, "-c", "import time; time.sleep(60)"],
                "log_file": str(td_boom / f"{d['dispatch_id']}.log"),
                "status": "starting",
                "timeout_sec": 1,
                "stall_timeout_sec": 30,
            },
        )
        spec_path = self.state_dir / "specs" / f"{wrk_boom['worker_id']}.json"
        spec_path.parent.mkdir(parents=True, exist_ok=True)
        spec_path.write_text(
            json.dumps(
                {
                    "worker_id": wrk_boom["worker_id"],
                    "dispatch_id": disp_boom["dispatch_id"],
                    "task_id": task_boom["task_id"],
                    "run_id": run["run_id"],
                    "adapter": "generic",
                    "host": "local",
                    "workdir": str(td_boom),
                    "exec_command": [sys.executable, "-c", "import time; time.sleep(60)"],
                    "env": {},
                    "log_file": str(td_boom / f"{disp_boom['dispatch_id']}.log"),
                    "result_file": None,
                    "receipt_file": str(td_boom / f"{disp_boom['dispatch_id']}.receipt.json"),
                    "timeout_sec": 1,
                }
            ),
            encoding="utf-8",
        )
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


class TestA01CrossOsSshPaths(unittest.TestCase):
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

    def test_a01_cross_os_ssh_default_log_uses_private_state_logs_dir(self) -> None:
        fake_bin = self.tmp_dir / "fake-bin"
        fake_bin.mkdir(parents=True, exist_ok=True)
        ssh_invoked_marker = self.tmp_dir / "ssh_was_invoked"
        fake_ssh = fake_bin / "ssh"
        fake_ssh.write_text(
            f"#!{sys.executable}\n"
            "import pathlib, sys\n"
            f"pathlib.Path({str(ssh_invoked_marker)!r}).write_text(' '.join(sys.argv), encoding='utf-8')\n"
            "print('remote-ssh-hello')\n"
            "sys.exit(0)\n",
            encoding="utf-8",
        )
        fake_ssh.chmod(0o755)
        ssh_env = {"PATH": f"{fake_bin}:{os.environ.get('PATH', '')}"}

        rc_run, out_run, err_run = _run_cli(
            "run", "create", "--name", "a01-cross-os", state_dir=self.state_dir
        )
        self.assertEqual(rc_run, 0, err_run)
        run_id = json.loads(out_run)["run_id"]

        # Use a cross-OS remote path that cannot be mkdir'd locally (parent is a regular file on any OS)
        local_blocker = self.tmp_dir / "cannot_be_dir"
        local_blocker.write_text("file\n", encoding="utf-8")
        remote_task_dir = f"{local_blocker}/remote-task-1"
        remote_brief = f"{remote_task_dir}/TASK.md"

        rc_task, out_task, err_task = _run_cli(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "remote-task-1",
            "--brief",
            remote_brief,
            "--task-dir",
            remote_task_dir,
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_task, 0, err_task)
        task = json.loads(out_task)

        # Launch over SSH WITHOUT --log-file
        rc_start, out_start, err_start = _run_cli(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--host",
            "ubuntu-box",
            "--wait",
            "--",
            "/bin/true",
            state_dir=self.state_dir,
            extra_env=ssh_env,
        )
        self.assertEqual(rc_start, 0, err_start)
        started = json.loads(out_start)
        worker = started["worker"]
        disp = started["dispatch"]

        self.assertTrue(ssh_invoked_marker.is_file(), "SSH binary must be invoked on default remote launch")
        self.assertEqual(worker["status"], "exited")
        self.assertEqual(worker["exit_code"], 0)
        self.assertEqual(worker["termination_reason"], "normal_exit")

        expected_logs_dir = self.state_dir.resolve() / "logs"
        expected_log_path = expected_logs_dir / f"{disp['dispatch_id']}.log"
        self.assertEqual(Path(worker["log_file"]).resolve(), expected_log_path)
        self.assertTrue(expected_logs_dir.is_dir())
        self.assertTrue(expected_log_path.is_file())
        if os.name != "nt":
            self.assertEqual(stat.S_IMODE(expected_logs_dir.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(expected_log_path.stat().st_mode), 0o600)

        # `mao worker read` reads the SSH output from the local managed log file
        rc_read, out_read, err_read = _run_cli(
            "worker", "read", worker["worker_id"], state_dir=self.state_dir
        )
        self.assertEqual(rc_read, 0, err_read)
        self.assertIn("remote-ssh-hello", json.loads(out_read)["log_tail"])

    def test_a01_supervisor_mkdir_failure_settles_cleanly_with_os_error(self) -> None:
        run = self.store.create_run("a01-mkdir", "mkdir error settlement")
        task_dir = self.tmp_dir / "tasks" / "mkdir-fail"
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("# Brief\n", encoding="utf-8")
        task = self.store.create_task(run["run_id"], "mkdir-fail", str(brief), task_dir=str(task_dir))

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
        self.assertTrue(res["settled"])
        self.assertEqual(res["worker"]["status"], "exited")
        self.assertEqual(res["worker"]["termination_reason"], "spawn_failed")
        self.assertEqual(res["worker"]["exit_code"], 126)
        self.assertEqual(res["dispatch"]["status"], "failed")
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

    def test_a01_remote_tilde_paths_not_expanded_locally_and_expand_remotely(self) -> None:
        from mao.adapters import render_launch_spec, wrap_ssh_command

        rc_run, out_run, err_run = _run_cli(
            "run", "create", "--name", "a01-tilde", state_dir=self.state_dir
        )
        self.assertEqual(rc_run, 0, err_run)
        run_id = json.loads(out_run)["run_id"]

        # 1. Tilde paths passed to `task create` must NOT expand against coordinator's local HOME
        rc_t1, out_t1, err_t1 = _run_cli(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "tilde-remote",
            "--brief",
            "~/remote-work/TASK.md",
            "--task-dir",
            "~/remote-work",
            "--result-file",
            "~/remote-work/OUT.md",
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_t1, 0, err_t1)
        t1 = json.loads(out_t1)
        self.assertEqual(t1["brief_path"], "~/remote-work/TASK.md")
        self.assertEqual(t1["task_dir"], "~/remote-work")
        self.assertEqual(t1["result_file"], "~/remote-work/OUT.md")

        # 2. Omitting --task-dir with ~/... brief derives ~/... parent without local expansion
        rc_t2, out_t2, err_t2 = _run_cli(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "tilde-inferred",
            "--brief",
            "~/remote-work/sub/TASK.md",
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_t2, 0, err_t2)
        t2 = json.loads(out_t2)
        self.assertEqual(t2["task_dir"], "~/remote-work/sub")

        # 3. `--remote` also preserves relative remote paths without prepending local cwd
        rc_t3, out_t3, err_t3 = _run_cli(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "rel-remote",
            "--remote",
            "--brief",
            "workspace/job1/TASK.md",
            "--task-dir",
            "workspace/job1",
            state_dir=self.state_dir,
        )
        self.assertEqual(rc_t3, 0, err_t3)
        t3 = json.loads(out_t3)
        self.assertEqual(t3["brief_path"], "workspace/job1/TASK.md")
        self.assertEqual(t3["task_dir"], "workspace/job1")

        # 4. SSH wrapper expands ~/... via remote $HOME safely (including spaces/quotes, no injection)
        fake_remote_home = self.tmp_dir / "fake-remote-home"
        remote_sub = fake_remote_home / "work dir" / "it's ok"
        remote_sub.mkdir(parents=True, exist_ok=True)
        spec = render_launch_spec(
            adapter="generic",
            host="ubuntu-box",
            brief_path="~/work dir/it's ok/TASK.md",
            dispatch_id="2026-12-15-tilde-01",
            task_id=t1["task_id"],
            run_id=run_id,
            task_dir="~/work dir/it's ok",
            workdir="~/work dir/it's ok",
            state_dir=str(self.state_dir),
            result_file="~/work dir/it's ok/OUT.md",
            command_template=[
                sys.executable,
                "-c",
                "import json, os; print(json.dumps({'cwd': os.getcwd(), 'td': os.environ['MAO_TASK_DIR'], 'rcpt': os.environ['MAO_RECEIPT_FILE']}))",
            ],
            timeout_sec=10,
        )
        remote_script = spec.exec_command[-1]
        self.assertIn('cd "$HOME"/', remote_script)
        self.assertIn('export MAO_TASK_DIR="$HOME"/', remote_script)
        proc = subprocess.run(
            ["/bin/sh", "-c", remote_script],
            env={"HOME": str(fake_remote_home), "PATH": os.environ.get("PATH", "")},
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        observed = json.loads(proc.stdout.strip())
        self.assertEqual(Path(observed["cwd"]).resolve(), remote_sub.resolve())
        self.assertEqual(Path(observed["td"]).resolve(), remote_sub.resolve())
        self.assertEqual(
            Path(observed["rcpt"]).resolve(),
            (remote_sub / "2026-12-15-tilde-01.receipt.json").resolve(),
        )

        # Injection check: shell metacharacters after ~/ must stay literally quoted
        inj_cmd = wrap_ssh_command(
            "ubuntu-box",
            ["echo", "ok"],
            workdir="~/$(echo PWNED);touch /tmp/should-not-run",
            env={"MAO_TASK_DIR": "~/$(echo PWNED)"},
        )
        self.assertIn("cd \"$HOME\"/'$(echo PWNED);touch /tmp/should-not-run' || exit 126", inj_cmd[-1])
        self.assertIn("export MAO_TASK_DIR=\"$HOME\"/'$(echo PWNED)'", inj_cmd[-1])

        # 5. Control: local worker on a ~/... task still expands ~ against local HOME at launch
        fake_local_home = self.tmp_dir / "fake-local-home"
        local_sub = fake_local_home / "local-tilde-task"
        local_sub.mkdir(parents=True, exist_ok=True)
        (local_sub / "TASK.md").write_text("# Local Tilde Brief\n", encoding="utf-8")
        t_local = self.store.create_task(
            run_id,
            "tilde-local",
            "~/local-tilde-task/TASK.md",
            task_dir="~/local-tilde-task",
        )
        self.assertEqual(t_local["task_dir"], "~/local-tilde-task")
        with mock.patch.dict(os.environ, {"HOME": str(fake_local_home)}):
            dry_local = self.wm.start_worker(
                t_local["task_id"],
                adapter="generic",
                host="local",
                command_template=[sys.executable, "-c", "print('ok')"],
                dry_run=True,
            )
        self.assertEqual(
            Path(dry_local["launch_spec"]["workdir"]).resolve(), local_sub.resolve()
        )
        self.assertEqual(
            Path(dry_local["launch_spec"]["env"]["MAO_BRIEF_PATH"]).resolve(),
            (local_sub / "TASK.md").resolve(),
        )


def _create_legacy_v2_db(db_path: Path) -> sqlite3.Connection:
    """Create a genuine schema v2 SQLite database (matching eb7999d, before v3/v4 index)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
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
        "CREATE TABLE messages (seq INTEGER PRIMARY KEY AUTOINCREMENT, message_id TEXT NOT NULL UNIQUE, "
        "run_id TEXT NOT NULL REFERENCES runs(run_id), task_id TEXT REFERENCES tasks(task_id), "
        "dispatch_id TEXT REFERENCES dispatches(dispatch_id), recipient TEXT NOT NULL, sender TEXT NOT NULL, "
        "kind TEXT NOT NULL CHECK(kind IN ('worker_done','escalation','question','heartbeat','info')), "
        "subject TEXT NOT NULL DEFAULT '', body TEXT NOT NULL DEFAULT '', payload_json TEXT NOT NULL DEFAULT '{}', "
        "thread_id TEXT, reply_to TEXT, created_at TEXT NOT NULL, acked_at TEXT, acked_by TEXT)"
    )
    conn.execute("PRAGMA user_version = 2")
    return conn


class TestP012LegacyUpgradeRecovery(unittest.TestCase):
    """P0-12: Pre-index conflict detection and `mao db recover-upgrade` for legacy v0/v2 stores."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-p012-")
        self.tmp_dir = Path(self._tmp.name)
        self._spawned_procs: list[subprocess.Popen] = []

    def tearDown(self) -> None:
        for proc in self._spawned_procs:
            if proc.poll() is None:
                try:
                    terminate_process_group(proc.pid, os.getpgid(proc.pid), grace_sec=1.0, proc=proc)
                except OSError:
                    terminate_process_group(proc.pid, None, grace_sec=1.0, proc=proc)
        self._tmp.cleanup()

    def test_p0_12_legacy_v2_duplicate_starting_workers_actionable_error_and_recover_upgrade(self) -> None:
        v2_state = self.tmp_dir / "v2-dup-state"
        db_path = v2_state / "state.db"
        now = "2026-01-20T10:00:00Z"
        later = "2026-01-20T10:00:05Z"

        conn = _create_legacy_v2_db(db_path)
        conn.execute("INSERT INTO runs VALUES ('run-leg', 'Legacy', 'v2 upgrade', 'active', '{}', ?, ?)", (now, now))
        conn.execute(
            "INSERT INTO tasks VALUES ('t-dup', 'run-leg', 'work', 'Work', '/tmp/TASK.md', '/tmp', NULL, "
            "'dispatched', NULL, 'd-b', 'unverified', NULL, ?, ?)",
            (now, later),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-ok', 'run-leg', 'other', 'Other', '/tmp/OTHER.md', '/tmp', NULL, "
            "'ready', NULL, NULL, 'unverified', NULL, ?, ?)",
            (now, now),
        )
        # Exact eb7999d interleaved start sequence: d-a superseded ('stopped'), d-b current ('created'),
        # both registered as 'starting' with no spawned supervisor/child yet.
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-a', 't-dup', 'run-leg', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'stopped', 0, NULL, NULL, NULL, ?, NULL, ?)",
            (now, later),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-b', 't-dup', 'run-leg', 2, 'd-a', '', '/tmp', '/tmp/TASK.md', "
            "'created', 0, NULL, NULL, NULL, ?, NULL, NULL)",
            (later,),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-a', 'd-a', 't-dup', 'run-leg', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"/usr/bin/true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/a.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-b', 'd-b', 't-dup', 'run-leg', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"/usr/bin/true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/b.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        conn.commit()
        conn.close()

        # 1. Normal CLI commands fail with actionable ConflictError (exit 5) pointing to `db recover-upgrade`
        rc_list, _, err_list = _run_cli("run", "list", state_dir=v2_state)
        self.assertEqual(rc_list, 5, err_list)
        err_obj = json.loads(err_list)["error"]
        self.assertEqual(err_obj["code"], "conflict")
        self.assertIn("db recover-upgrade", err_obj["message"])
        self.assertIn("wrk-a", err_obj["message"])
        self.assertIn("wrk-b", err_obj["message"])
        self.assertEqual(err_obj["details"]["conflict_task_count"], 1)

        # DB rolled back cleanly at schema v2 with intact data
        chk = sqlite3.connect(str(db_path))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], 2)
        self.assertEqual(chk.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        chk.close()

        # 2. `mao db recover-upgrade --dry-run` opens WITHOUT DDL and inspects cleanly (JSON + human)
        rc_dry, out_dry, err_dry = _run_cli(
            "db", "recover-upgrade", "--dry-run", state_dir=v2_state
        )
        self.assertEqual(rc_dry, 0, err_dry)
        dry_res = json.loads(out_dry)
        self.assertTrue(dry_res["dry_run"])
        self.assertFalse(dry_res["upgraded"])
        self.assertEqual(dry_res["schema_version"], 2)
        self.assertTrue(dry_res["recoverable"])
        self.assertEqual(dry_res["conflict_task_count"], 1)
        planned_by_id = {
            w["worker_id"]: w for w in dry_res["conflicts"][0]["workers"]
        }
        self.assertEqual(planned_by_id["wrk-a"]["liveness"], "exited")
        self.assertEqual(planned_by_id["wrk-a"]["planned_action"], "retire")
        self.assertEqual(planned_by_id["wrk-b"]["liveness"], "exited")
        self.assertEqual(planned_by_id["wrk-b"]["planned_action"], "keep")

        human_dry = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--state-dir",
                str(v2_state),
                "db",
                "recover-upgrade",
                "--dry-run",
            ],
            cwd=str(REPO_ROOT),
            env=_clean_env(),
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        self.assertEqual(human_dry.returncode, 0, human_dry.stderr)
        self.assertIn("wrk-a", human_dry.stdout)
        self.assertIn("retire", human_dry.stdout)

        # Missing DB fails cleanly with NotFoundError (exit 3) without creating empty state.db
        missing_dir = self.tmp_dir / "does-not-exist-state"
        rc_miss, _, err_miss = _run_cli("db", "recover-upgrade", state_dir=missing_dir)
        self.assertEqual(rc_miss, 3, err_miss)
        self.assertEqual(json.loads(err_miss)["error"]["code"], "not_found")
        self.assertFalse((missing_dir / "state.db").exists())

        # Still at v2 after --dry-run
        chk2 = sqlite3.connect(str(db_path))
        self.assertEqual(chk2.execute("PRAGMA user_version").fetchone()[0], 2)
        chk2.close()

        # 3. `mao db recover-upgrade` retires dead superseded row and completes v4 upgrade
        rc_rec, out_rec, err_rec = _run_cli("db", "recover-upgrade", state_dir=v2_state)
        self.assertEqual(rc_rec, 0, err_rec)
        rec_res = json.loads(out_rec)
        self.assertTrue(rec_res["upgraded"])
        self.assertEqual(rec_res["previous_schema_version"], 2)
        self.assertEqual(rec_res["schema_version"], SCHEMA_VERSION)
        self.assertEqual([w["worker_id"] for w in rec_res["retired_workers"]], ["wrk-a"])
        self.assertEqual([w["worker_id"] for w in rec_res["kept_workers"]], ["wrk-b"])

        # Verify SQLite v4 schema, partial unique index, integrity, and preserved history
        chk3 = sqlite3.connect(str(db_path))
        self.assertEqual(chk3.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk3.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(chk3.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertIsNotNone(
            chk3.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' "
                "AND name = 'idx_workers_one_active_per_task'"
            ).fetchone()
        )
        chk3.close()

        store = MaoStore(v2_state)
        wa = store.get_worker("wrk-a")
        wb = store.get_worker("wrk-b")
        self.assertEqual(wa["status"], "exited")
        self.assertEqual(wa["termination_reason"], "legacy_upgrade_retired")
        self.assertEqual(wb["status"], "starting")
        self.assertEqual(store.get_task("t-ok")["status"], "ready")

        # 4. All normal CLI operations now succeed cleanly
        rc_rl, out_rl, err_rl = _run_cli("run", "list", state_dir=v2_state)
        self.assertEqual(rc_rl, 0, err_rl)
        self.assertEqual(len(json.loads(out_rl)["runs"]), 1)

        rc_st, out_st, err_st = _run_cli("worker", "stop", "wrk-b", state_dir=v2_state)
        self.assertEqual(rc_st, 0, err_st)
        self.assertEqual(json.loads(out_st)["status"], "stopped")

        rc_chk, _, err_chk = _run_cli("check", "--run", "run-leg", state_dir=v2_state)
        self.assertEqual(rc_chk, 0, err_chk)

        # 5. Idempotent re-run on already-v4 DB exits 0 with already_current=True
        rc_again, out_again, err_again = _run_cli("db", "recover-upgrade", state_dir=v2_state)
        self.assertEqual(rc_again, 0, err_again)
        again_res = json.loads(out_again)
        self.assertTrue(again_res["already_current"])
        self.assertFalse(again_res["upgraded"])

    def test_p0_12_recover_upgrade_never_retires_live_workers_and_recovers_after_one_exits(self) -> None:
        v2_state = self.tmp_dir / "v2-live-state"
        db_path = v2_state / "state.db"
        now = "2026-01-20T11:00:00Z"

        p1 = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        p2 = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        self._spawned_procs.extend([p1, p2])

        conn = _create_legacy_v2_db(db_path)
        conn.execute("INSERT INTO runs VALUES ('run-live', 'Live', '', 'active', '{}', ?, ?)", (now, now))
        conn.execute(
            "INSERT INTO tasks VALUES ('t-live', 'run-live', 'live', 'Live', '/tmp/TASK.md', '/tmp', NULL, "
            "'running', NULL, 'd-2', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-1', 't-live', 'run-live', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'running', 0, NULL, NULL, NULL, ?, ?, NULL)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-2', 't-live', 'run-live', 2, 'd-1', '', '/tmp', '/tmp/TASK.md', "
            "'running', 0, NULL, NULL, NULL, ?, ?, NULL)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-1', 'd-1', 't-live', 'run-live', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"sleep\"]', NULL, ?, ?, NULL, "
            "'/tmp/1.log', NULL, 'running', NULL, NULL, 0, ?, 0, 0, ?, NULL, NULL)",
            (p1.pid, os.getpgid(p1.pid), now, now),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-2', 'd-2', 't-live', 'run-live', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"sleep\"]', NULL, ?, ?, NULL, "
            "'/tmp/2.log', NULL, 'running', NULL, NULL, 0, ?, 0, 0, ?, NULL, NULL)",
            (p2.pid, os.getpgid(p2.pid), now, now),
        )
        conn.commit()
        conn.close()

        # Both default and --force MUST refuse when 2 live local processes conflict
        for extra in ([], ["--force"]):
            rc, _, err = _run_cli("db", "recover-upgrade", *extra, state_dir=v2_state)
            self.assertEqual(rc, 5, err)
            self.assertEqual(json.loads(err)["error"]["code"], "conflict")

        # Still at v2 and untouched (no WAL sidecar created on refused recovery)
        self.assertFalse((v2_state / "state.db-wal").exists())
        chk = sqlite3.connect(str(db_path))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], 2)
        chk.close()

        # Terminate p1 (now 1 dead + 1 live): recover-upgrade retires ONLY wrk-1 and preserves live wrk-2
        terminate_process_group(p1.pid, os.getpgid(p1.pid), grace_sec=1.0, proc=p1)
        self.assertFalse(is_pid_alive(p1.pid))
        self.assertTrue(is_pid_alive(p2.pid))

        rc_ok, out_ok, err_ok = _run_cli("db", "recover-upgrade", state_dir=v2_state)
        self.assertEqual(rc_ok, 0, err_ok)
        res_ok = json.loads(out_ok)
        self.assertTrue(res_ok["upgraded"])
        self.assertEqual([w["worker_id"] for w in res_ok["retired_workers"]], ["wrk-1"])
        self.assertEqual([w["worker_id"] for w in res_ok["kept_workers"]], ["wrk-2"])

        store = MaoStore(v2_state)
        self.assertEqual(store.get_worker("wrk-1")["status"], "exited")
        self.assertEqual(store.get_dispatch("d-1")["status"], "failed")
        self.assertEqual(store.get_worker("wrk-2")["status"], "running")
        self.assertEqual(store.get_dispatch("d-2")["status"], "running")

    def test_p0_12_legacy_v0_and_remote_unverifiable_conflict_requires_force(self) -> None:
        # Subtest A: Legacy v0 DB (no supervisor_pid / created_at / termination_reason columns)
        v0_state = self.tmp_dir / "v0-dup-state"
        v0_db = v0_state / "state.db"
        v0_state.mkdir(parents=True, exist_ok=True)
        now = "2026-01-10T09:00:00Z"

        from tests.test_correctness_recovery import _LEGACY_V0_STATEMENTS

        c0 = sqlite3.connect(str(v0_db))
        c0.execute("PRAGMA foreign_keys = ON")
        for stmt in _LEGACY_V0_STATEMENTS:
            c0.execute(stmt)
        c0.execute("INSERT INTO runs VALUES ('run-v0', 'V0', '', 'active', '{}', ?, ?)", (now, now))
        c0.execute(
            "INSERT INTO tasks VALUES ('t-v0', 'run-v0', 'v0', 'V0', '/tmp/TASK.md', '/tmp', NULL, "
            "'dispatched', NULL, 'd-v0-2', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        c0.execute(
            "INSERT INTO dispatches VALUES ('d-v0-1', 't-v0', 'run-v0', 1, NULL, '', '/tmp', '/tmp/TASK.md', 'stopped', ?, NULL, ?)",
            (now, now),
        )
        c0.execute(
            "INSERT INTO dispatches VALUES ('d-v0-2', 't-v0', 'run-v0', 2, 'd-v0-1', '', '/tmp', '/tmp/TASK.md', 'created', ?, NULL, NULL)",
            (now,),
        )
        c0.execute(
            "INSERT INTO workers VALUES ('wrk-v0-1', 'd-v0-1', 't-v0', 'run-v0', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, '/tmp/1.log', NULL, "
            "'starting', NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        c0.execute(
            "INSERT INTO workers VALUES ('wrk-v0-2', 'd-v0-2', 't-v0', 'run-v0', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, '/tmp/2.log', NULL, "
            "'starting', NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        c0.commit()
        c0.close()

        with self.assertRaises(ConflictError) as cm:
            MaoStore(v0_state)
        self.assertIn("db recover-upgrade", cm.exception.message)

        rc_v0_dry, out_v0_dry, err_v0_dry = _run_cli(
            "db", "recover-upgrade", "--dry-run", state_dir=v0_state
        )
        self.assertEqual(rc_v0_dry, 0, err_v0_dry)
        self.assertEqual(json.loads(out_v0_dry)["schema_version"], 0)

        rc_v0, out_v0, err_v0 = _run_cli("db", "recover-upgrade", state_dir=v0_state)
        self.assertEqual(rc_v0, 0, err_v0)
        self.assertEqual(json.loads(out_v0)["schema_version"], SCHEMA_VERSION)
        v0_store = MaoStore(v0_state)
        self.assertEqual(v0_store.get_worker("wrk-v0-1")["status"], "exited")
        self.assertEqual(v0_store.get_worker("wrk-v0-2")["status"], "starting")

        # Subtest B: Remote unverifiable workers in legacy v2 DB require explicit --force
        rem_state = self.tmp_dir / "v2-remote-state"
        rem_db = rem_state / "state.db"
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait(timeout=5)

        cr = _create_legacy_v2_db(rem_db)
        cr.execute("INSERT INTO runs VALUES ('run-rem', 'Rem', '', 'active', '{}', ?, ?)", (now, now))
        cr.execute(
            "INSERT INTO tasks VALUES ('t-rem', 'run-rem', 'rem', 'Rem', '/remote/TASK.md', '/remote', NULL, "
            "'running', NULL, 'dr-2', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        cr.execute(
            "INSERT INTO dispatches VALUES ('dr-1', 't-rem', 'run-rem', 1, NULL, '', '/remote', '/remote/TASK.md', "
            "'stopped', 0, NULL, NULL, NULL, ?, ?, ?)",
            (now, now, now),
        )
        cr.execute(
            "INSERT INTO dispatches VALUES ('dr-2', 't-rem', 'run-rem', 2, 'dr-1', '', '/remote', '/remote/TASK.md', "
            "'running', 0, NULL, NULL, NULL, ?, ?, NULL)",
            (now, now),
        )
        cr.execute(
            "INSERT INTO workers VALUES ('wr-1', 'dr-1', 't-rem', 'run-rem', 'generic', 'ubuntu-box', '/remote', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"ssh\"]', NULL, ?, ?, NULL, "
            "'/tmp/r1.log', NULL, 'running', NULL, NULL, 0, ?, 0, 0, ?, NULL, NULL)",
            (dead.pid, dead.pid, now, now),
        )
        cr.execute(
            "INSERT INTO workers VALUES ('wr-2', 'dr-2', 't-rem', 'run-rem', 'generic', 'ubuntu-box', '/remote', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"ssh\"]', NULL, ?, ?, NULL, "
            "'/tmp/r2.log', NULL, 'running', NULL, NULL, 0, ?, 0, 0, ?, NULL, NULL)",
            (dead.pid, dead.pid, now, now),
        )
        cr.commit()
        cr.close()

        rc_noforce, _, err_noforce = _run_cli("db", "recover-upgrade", state_dir=rem_state)
        self.assertEqual(rc_noforce, 5, err_noforce)
        self.assertIn("--force", json.loads(err_noforce)["error"]["message"])

        rc_force, out_force, err_force = _run_cli(
            "db", "recover-upgrade", "--force", state_dir=rem_state
        )
        self.assertEqual(rc_force, 0, err_force)
        res_force = json.loads(out_force)
        self.assertEqual([w["worker_id"] for w in res_force["retired_workers"]], ["wr-1"])
        self.assertEqual([w["worker_id"] for w in res_force["kept_workers"]], ["wr-2"])
        rem_store = MaoStore(rem_state)
        self.assertEqual(rem_store.get_worker("wr-1")["status"], "exited")
        self.assertEqual(rem_store.get_worker("wr-2")["status"], "running")

        # Subtest C: All conflicting rows superseded/dead -> all retired, 0 kept, human output clean
        sup_state = self.tmp_dir / "v2 all superseded"
        sup_db = sup_state / "state.db"
        cs = _create_legacy_v2_db(sup_db)
        cs.execute("INSERT INTO runs VALUES ('run-sup', 'Sup', '', 'active', '{}', ?, ?)", (now, now))
        cs.execute(
            "INSERT INTO tasks VALUES ('t-sup', 'run-sup', 'sup', 'Sup', '/tmp/TASK.md', '/tmp', NULL, "
            "'failed', NULL, 'ds-3', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        cs.execute(
            "INSERT INTO dispatches VALUES ('ds-1', 't-sup', 'run-sup', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'stopped', 0, NULL, NULL, NULL, ?, NULL, ?)",
            (now, now),
        )
        cs.execute(
            "INSERT INTO dispatches VALUES ('ds-2', 't-sup', 'run-sup', 2, 'ds-1', '', '/tmp', '/tmp/TASK.md', "
            "'stopped', 0, NULL, NULL, NULL, ?, NULL, ?)",
            (now, now),
        )
        cs.execute(
            "INSERT INTO dispatches VALUES ('ds-3', 't-sup', 'run-sup', 3, 'ds-2', '', '/tmp', '/tmp/TASK.md', "
            "'failed', 1, 'later failure', NULL, NULL, ?, ?, ?)",
            (now, now, now),
        )
        cs.execute(
            "INSERT INTO workers VALUES ('ws-1', 'ds-1', 't-sup', 'run-sup', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/s1.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        cs.execute(
            "INSERT INTO workers VALUES ('ws-2', 'ds-2', 't-sup', 'run-sup', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/s2.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        cs.commit()
        cs.close()

        # Error message shell-quotes state_dir with spaces cleanly
        rc_sp, _, err_sp = _run_cli("run", "list", state_dir=sup_state)
        self.assertEqual(rc_sp, 5, err_sp)
        self.assertIn(f"'{sup_state.resolve()}'", json.loads(err_sp)["error"]["message"])

        human_rec = subprocess.run(
            [
                sys.executable,
                "-m",
                "mao",
                "--state-dir",
                str(sup_state),
                "db",
                "recover-upgrade",
            ],
            cwd=str(REPO_ROOT),
            env=_clean_env(),
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        self.assertEqual(human_rec.returncode, 0, human_rec.stderr)
        self.assertIn("Retired: 2 | Kept: 0", human_rec.stdout)
        self.assertIn("retired ws-1", human_rec.stdout)
        self.assertIn("retired ws-2", human_rec.stdout)
        sup_store = MaoStore(sup_state)
        self.assertEqual(sup_store.get_worker("ws-1")["status"], "exited")
        self.assertEqual(sup_store.get_worker("ws-2")["status"], "exited")


if __name__ == "__main__":
    unittest.main()
