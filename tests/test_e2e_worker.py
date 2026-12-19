"""End-to-end CLI and real detached worker lifecycle tests for mao."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time
import unittest

from mao._supervisor import is_pid_alive, terminate_process_group
from mao.db import MaoStore
from mao.worker import ACTIVE_WORKER_STATUSES

REPO_ROOT = Path(__file__).resolve().parent.parent
BIN_MAO = REPO_ROOT / "bin" / "mao"


class TestE2EWorkerCLI(unittest.TestCase):
    """Exercise the real mao CLI with detached fake-agent shell scripts."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-e2e-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.tasks_dir = self.tmp_dir / "tasks"
        self.scripts_dir = self.tmp_dir / "scripts"
        self.tasks_dir.mkdir(parents=True, exist_ok=True)
        self.scripts_dir.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        # Ensure every spawned worker/child process is terminated before removing temp dirs.
        db_file = self.state_dir / "state.db"
        if db_file.is_file():
            try:
                store = MaoStore(self.state_dir)
                for worker in store.list_workers():
                    if worker["status"] in ACTIVE_WORKER_STATUSES:
                        self._run_mao(
                            "worker",
                            "stop",
                            worker["worker_id"],
                            "--reason",
                            "Test tearDown cleanup",
                            expect_ok=False,
                        )
                    pid = worker.get("pid")
                    pgid = worker.get("pgid")
                    if is_pid_alive(pid):
                        terminate_process_group(pid, pgid, grace_sec=1.0)
            except Exception:
                pass
        self._tmp.cleanup()

    def _cli_env(self) -> dict[str, str]:
        env = os.environ.copy()
        existing = env.get("PYTHONPATH", "")
        parts = [p for p in existing.split(os.pathsep) if p] if existing else []
        repo_str = str(REPO_ROOT)
        if repo_str not in parts:
            parts.insert(0, repo_str)
        env["PYTHONPATH"] = os.pathsep.join(parts)
        return env

    def _run_mao(
        self,
        *args: str,
        expect_ok: bool = True,
        use_bin: bool = False,
        timeout: float = 15.0,
    ) -> tuple[int, dict | None, str, str]:
        if use_bin:
            base_cmd = [str(BIN_MAO)]
        else:
            base_cmd = [sys.executable, "-m", "mao"]
        cmd = [*base_cmd, "--json", "--state-dir", str(self.state_dir), *args]
        proc = subprocess.run(
            cmd,
            cwd=str(self.tmp_dir),
            env=self._cli_env(),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        parsed: dict | None = None
        if proc.returncode == 0 and proc.stdout.strip():
            parsed = json.loads(proc.stdout)
        elif proc.returncode != 0 and proc.stderr.strip():
            try:
                parsed = json.loads(proc.stderr)
            except json.JSONDecodeError:
                parsed = None
        if expect_ok and proc.returncode != 0:
            self.fail(
                f"mao CLI failed (rc={proc.returncode}) for {cmd}\n"
                f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            )
        return proc.returncode, parsed, proc.stdout, proc.stderr

    def _write_brief(self, slug: str, body: str) -> tuple[Path, Path, Path]:
        task_dir = self.tasks_dir / slug
        task_dir.mkdir(parents=True, exist_ok=True)
        brief_path = task_dir / "TASK.md"
        brief_path.write_text(body, encoding="utf-8")
        result_file = task_dir / "RESULT.md"
        return task_dir, brief_path, result_file

    def _write_script(self, name: str, content: str) -> Path:
        script_path = self.scripts_dir / name
        script_path.write_text(content, encoding="utf-8")
        script_path.chmod(script_path.stat().st_mode | stat.S_IXUSR)
        return script_path

    # ------------------------------------------------------------------
    # 1. Happy-path full workflow (via ./bin/mao)
    # ------------------------------------------------------------------

    def test_e2e_happy_path_full_workflow(self) -> None:
        _, run, _, _ = self._run_mao(
            "run", "create", "--name", "E2E Happy Run", "--objective", "Verify full flow", use_bin=True
        )
        assert run is not None
        run_id = run["run_id"]

        task_dir_a, brief_a, result_a = self._write_brief("task-a", "# Task A\nProduce output A.\n")
        _, brief_b, result_b = self._write_brief("task-b", "# Task B\nDepends on A.\n")

        _, task_a, _, _ = self._run_mao(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "task-a",
            "--brief",
            str(brief_a),
            "--task-dir",
            str(task_dir_a),
            "--result-file",
            str(result_a),
            use_bin=True,
        )
        assert task_a is not None
        self.assertEqual(task_a["status"], "ready")

        _, task_b, _, _ = self._run_mao(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "task-b",
            "--brief",
            str(brief_b),
            "--result-file",
            str(result_b),
            "--depends-on",
            task_a["task_id"],
            use_bin=True,
        )
        assert task_b is not None
        self.assertEqual(task_b["status"], "pending")

        # Fake worker reads $MAO_BRIEF_PATH, writes $MAO_RESULT_FILE, logs progress, writes $MAO_RECEIPT_FILE
        worker_script = self._write_script(
            "happy_worker.sh",
            """#!/bin/sh
set -eu
echo "Worker starting for dispatch $MAO_DISPATCH_ID"
BRIEF_CONTENT=$(cat "$MAO_BRIEF_PATH")
echo "Read brief successfully"
printf "# Deliverable\\nFrom brief:\\n%s\\n" "$BRIEF_CONTENT" > "$MAO_RESULT_FILE"
echo "Wrote deliverable to $MAO_RESULT_FILE"
printf '{"dispatch_id":"%s","outcome":"succeeded","summary":"Completed task A cleanly","files_changed":["%s"],"remaining_work":""}\n' "$MAO_DISPATCH_ID" "$MAO_RESULT_FILE" > "$MAO_RECEIPT_FILE"
echo "Wrote receipt to $MAO_RECEIPT_FILE"
""",
        )

        _, start_res, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task_a["task_id"],
            "--agent",
            "generic",
            "--timeout",
            "10",
            "--stall-timeout",
            "5",
            "--",
            "/bin/sh",
            str(worker_script),
            use_bin=True,
        )
        assert start_res is not None
        worker_id = start_res["worker"]["worker_id"]
        dispatch_id = start_res["dispatch"]["dispatch_id"]

        # Wait for worker_done via mao check --wait
        _, check_res, _, _ = self._run_mao(
            "check",
            "--run",
            run_id,
            "--wait",
            "--timeout",
            "10",
            "--poll-interval",
            "0.1",
            use_bin=True,
        )
        assert check_res is not None
        self.assertFalse(check_res["timed_out"])
        done_msgs = [m for m in check_res["messages"] if m["kind"] == "worker_done"]
        self.assertEqual(len(done_msgs), 1)
        self.assertEqual(done_msgs[0]["dispatch_id"], dispatch_id)
        self.assertEqual(done_msgs[0]["payload"]["outcome"], "succeeded")

        # Ack the worker_done message and verify inbox drains
        _, ack_res, _, _ = self._run_mao(
            "check",
            "--run",
            run_id,
            "--ack",
            done_msgs[0]["message_id"],
            use_bin=True,
        )
        assert ack_res is not None
        self.assertEqual([m["message_id"] for m in ack_res["acked"]], [done_msgs[0]["message_id"]])
        self.assertEqual(ack_res["messages"], [])

        # Verify task A is completed, task B is now ready, receipt recorded, deliverable written
        _, task_a_after, _, _ = self._run_mao("task", "show", task_a["task_id"], use_bin=True)
        assert task_a_after is not None
        self.assertEqual(task_a_after["status"], "completed")
        self.assertTrue(result_a.is_file())
        self.assertIn("Produce output A.", result_a.read_text(encoding="utf-8"))

        _, ready_res, _, _ = self._run_mao("task", "ready", "--run", run_id, use_bin=True)
        assert ready_res is not None
        self.assertEqual([t["task_id"] for t in ready_res["tasks"]], [task_b["task_id"]])

        _, rcpt_show, _, _ = self._run_mao("receipt", "show", dispatch_id, use_bin=True)
        assert rcpt_show is not None
        self.assertEqual(rcpt_show["outcome"], "succeeded")
        self.assertEqual(rcpt_show["summary"], "Completed task A cleanly")
        self.assertEqual(rcpt_show["files_changed"], [str(result_a.resolve())])

        # mao worker read returns log tail and deliverable size
        _, read_res, _, _ = self._run_mao("worker", "read", worker_id, "--tail", "50", use_bin=True)
        assert read_res is not None
        self.assertIn("Read brief successfully", read_res["log_tail"])
        self.assertIn("Wrote receipt to", read_res["log_tail"])
        self.assertTrue(read_res["result_exists"])
        self.assertGreater(read_res["result_size"], 0)

        # mao receipt verify & mao task verify succeed
        _, rv, _, _ = self._run_mao(
            "receipt",
            "verify",
            dispatch_id,
            "--status",
            "verified",
            "--notes",
            "Checked RESULT.md contents",
            use_bin=True,
        )
        assert rv is not None
        self.assertEqual(rv["verification_status"], "verified")

        _, tv, _, _ = self._run_mao(
            "task",
            "verify",
            task_a["task_id"],
            "--status",
            "verified",
            "--notes",
            "Coordinator sign-off",
            use_bin=True,
        )
        assert tv is not None
        self.assertEqual(tv["verification_status"], "verified")
        self.assertEqual(tv["verification_notes"], "Coordinator sign-off")

        # mao worker release succeeds and mao run stop succeeds
        _, rel, _, _ = self._run_mao("worker", "release", worker_id, use_bin=True)
        assert rel is not None
        self.assertEqual(rel["status"], "released")
        self.assertIsNotNone(rel["released_at"])

        _, stopped, _, _ = self._run_mao("run", "stop", run_id, use_bin=True)
        assert stopped is not None
        self.assertEqual(stopped["run"]["status"], "stopped")

    # ------------------------------------------------------------------
    # 2. No-receipt = unverified (never assumed successful)
    # ------------------------------------------------------------------

    def test_e2e_no_receipt_marks_unverified_and_failed(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "No Receipt Run")
        assert run is not None
        run_id = run["run_id"]
        task_dir, brief, _ = self._write_brief("silent-exit", "# Exit 0 without receipt\n")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "silent-exit", "--brief", str(brief),
            "--task-dir", str(task_dir),
        )
        assert task is not None

        no_receipt_script = self._write_script(
            "no_receipt.sh",
            """#!/bin/sh
echo "Doing work but forgetting to write receipt..."
exit 0
""",
        )

        _, start_res, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--timeout",
            "10",
            "--",
            "/bin/sh",
            str(no_receipt_script),
        )
        assert start_res is not None
        dispatch_id = start_res["dispatch"]["dispatch_id"]
        worker_id = start_res["worker"]["worker_id"]

        _, check_res, _, _ = self._run_mao(
            "check", "--run", run_id, "--wait", "--timeout", "10", "--poll-interval", "0.1"
        )
        assert check_res is not None
        self.assertFalse(check_res["timed_out"])
        esc_msgs = [m for m in check_res["messages"] if m["kind"] == "escalation"]
        self.assertGreaterEqual(len(esc_msgs), 1)
        self.assertIn("unverified", esc_msgs[0]["subject"].lower())

        _, disp_after, _, _ = self._run_mao("dispatch", "show", dispatch_id)
        assert disp_after is not None
        self.assertEqual(disp_after["status"], "unverified")
        self.assertIsNone(disp_after["receipt"])

        _, task_after, _, _ = self._run_mao("task", "show", task["task_id"])
        assert task_after is not None
        self.assertEqual(task_after["status"], "failed")
        self.assertNotEqual(task_after["status"], "completed")

        # Attempting to verify task without receipt fails with non-zero exit code (2)
        rc, err_obj, _, _ = self._run_mao(
            "task",
            "verify",
            task["task_id"],
            "--status",
            "verified",
            "--notes",
            "Should fail",
            expect_ok=False,
        )
        self.assertNotEqual(rc, 0)
        self.assertEqual(rc, 2)
        assert err_obj is not None
        self.assertEqual(err_obj["error"]["code"], "validation_error")

        # Clean release
        self._run_mao("worker", "release", worker_id)

    # ------------------------------------------------------------------
    # 3. Hard timeout enforcement
    # ------------------------------------------------------------------

    def test_e2e_hard_timeout_enforcement(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Timeout Run")
        assert run is not None
        run_id = run["run_id"]
        task_dir, brief, _ = self._write_brief("sleeper", "# Sleep too long\n")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "sleeper", "--brief", str(brief),
            "--task-dir", str(task_dir),
        )
        assert task is not None

        sleep_script = self._write_script(
            "sleep_forever.sh",
            """#!/bin/sh
echo "Starting long sleep"
exec sleep 30
""",
        )

        t0 = time.monotonic()
        _, start_res, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--timeout",
            "1",
            "--stall-timeout",
            "30",
            "--",
            "/bin/sh",
            str(sleep_script),
        )
        assert start_res is not None
        worker_id = start_res["worker"]["worker_id"]
        dispatch_id = start_res["dispatch"]["dispatch_id"]

        _, check_res, _, _ = self._run_mao(
            "check", "--run", run_id, "--wait", "--timeout", "8", "--poll-interval", "0.1"
        )
        elapsed = time.monotonic() - t0
        assert check_res is not None
        self.assertFalse(check_res["timed_out"])
        self.assertLess(elapsed, 6.0, "Hard timeout should terminate worker promptly (~1s)")

        timeout_msgs = [
            m
            for m in check_res["messages"]
            if m["kind"] == "escalation" and m["subject"] == "Worker timed out"
        ]
        self.assertEqual(len(timeout_msgs), 1, f"Expected 'Worker timed out' escalation, got: {check_res['messages']}")

        _, w_status, _, _ = self._run_mao("worker", "status", worker_id)
        assert w_status is not None
        self.assertEqual(w_status["worker"]["status"], "timed_out")
        self.assertFalse(w_status["pid_alive"])

        _, disp_after, _, _ = self._run_mao("dispatch", "show", dispatch_id)
        assert disp_after is not None
        self.assertEqual(disp_after["status"], "failed")

        _, task_after, _, _ = self._run_mao("task", "show", task["task_id"])
        assert task_after is not None
        self.assertEqual(task_after["status"], "failed")

        self._run_mao("worker", "release", worker_id)

    # ------------------------------------------------------------------
    # 4. Stall detection, stop, and retry
    # ------------------------------------------------------------------

    def test_e2e_stall_detection_stop_and_retry(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Stall Retry Run")
        assert run is not None
        run_id = run["run_id"]
        task_dir, brief, result_file = self._write_brief("staller", "# Stall then retry\n")
        _, task, _, _ = self._run_mao(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "staller",
            "--brief",
            str(brief),
            "--task-dir",
            str(task_dir),
            "--result-file",
            str(result_file),
        )
        assert task is not None

        silent_script = self._write_script(
            "silent_sleep.sh",
            """#!/bin/sh
exec sleep 30
""",
        )

        _, start1, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--stall-timeout",
            "1",
            "--timeout",
            "30",
            "--",
            "/bin/sh",
            str(silent_script),
        )
        assert start1 is not None
        w1 = start1["worker"]["worker_id"]
        d1 = start1["dispatch"]["dispatch_id"]
        d1_task_dir = start1["dispatch"]["task_dir"]

        # Wait for stall detection via mao check --wait (~1.1-1.5s)
        _, check_stall, _, _ = self._run_mao(
            "check", "--run", run_id, "--wait", "--timeout", "6", "--poll-interval", "0.1"
        )
        assert check_stall is not None
        self.assertFalse(check_stall["timed_out"])
        stall_msgs = [
            m
            for m in check_stall["messages"]
            if m["kind"] == "escalation" and "stalled" in m["subject"].lower()
        ]
        self.assertEqual(len(stall_msgs), 1)

        # Verify worker status reports stalled, and re-checking does NOT emit duplicate escalations
        _, w1_status, _, _ = self._run_mao("worker", "status", w1)
        assert w1_status is not None
        self.assertEqual(w1_status["worker"]["status"], "stalled")
        self.assertTrue(w1_status["stalled"])

        _, check_again, _, _ = self._run_mao("check", "--run", run_id)
        assert check_again is not None
        stall_msgs_again = [
            m
            for m in check_again["messages"]
            if m["kind"] == "escalation" and "stalled" in m["subject"].lower()
        ]
        self.assertEqual(len(stall_msgs_again), 1, "Stall escalation should be deduplicated")

        # Release MUST be rejected while worker is stalled
        rc_rel, err_rel, _, _ = self._run_mao("worker", "release", w1, expect_ok=False)
        self.assertEqual(rc_rel, 5)
        assert err_rel is not None
        self.assertEqual(err_rel["error"]["code"], "conflict")

        # Stop stalled worker cleanly
        _, stopped_w1, _, _ = self._run_mao(
            "worker", "stop", w1, "--reason", "Stalled past 1s threshold"
        )
        assert stopped_w1 is not None
        self.assertEqual(stopped_w1["status"], "stopped")

        _, w1_after_stop, _, _ = self._run_mao("worker", "status", w1)
        assert w1_after_stop is not None
        self.assertFalse(w1_after_stop["pid_alive"])

        # Re-dispatch with --retry-of <d1> --changes "Reduced scope" using a succeeding script
        retry_script = self._write_script(
            "retry_success.sh",
            """#!/bin/sh
set -eu
echo "Retry attempt $MAO_DISPATCH_ID (retry_of=$MAO_RETRY_OF)"
printf "Retry succeeded for %s (retry_of=%s)\\n" "$MAO_DISPATCH_ID" "$MAO_RETRY_OF" > "$MAO_RESULT_FILE"
printf '{"dispatch_id":"%s","outcome":"succeeded","summary":"Succeeded with reduced scope","files_changed":["%s"],"remaining_work":""}\n' "$MAO_DISPATCH_ID" "$MAO_RESULT_FILE" > "$MAO_RECEIPT_FILE"
""",
        )

        _, start2, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "generic",
            "--retry-of",
            d1,
            "--changes",
            "Reduced scope",
            "--timeout",
            "10",
            "--stall-timeout",
            "5",
            "--",
            "/bin/sh",
            str(retry_script),
        )
        assert start2 is not None
        w2 = start2["worker"]["worker_id"]
        d2 = start2["dispatch"]["dispatch_id"]
        self.assertEqual(start2["dispatch"]["retry_of"], d1)
        self.assertEqual(start2["dispatch"]["task_dir"], d1_task_dir)
        self.assertEqual(start2["dispatch"]["change_summary"], "Reduced scope")

        # Wait for retry worker_done
        _, check_done, _, _ = self._run_mao(
            "check",
            "--run",
            run_id,
            "--types",
            "worker_done",
            "--wait",
            "--timeout",
            "10",
            "--poll-interval",
            "0.1",
        )
        assert check_done is not None
        self.assertFalse(check_done["timed_out"])
        self.assertEqual(len(check_done["messages"]), 1)
        self.assertEqual(check_done["messages"][0]["dispatch_id"], d2)

        # Verify task completed and dispatch show displays full 2-attempt retry_chain
        _, task_done, _, _ = self._run_mao("task", "show", task["task_id"])
        assert task_done is not None
        self.assertEqual(task_done["status"], "completed")

        _, disp2, _, _ = self._run_mao("dispatch", "show", d2)
        assert disp2 is not None
        self.assertEqual(disp2["status"], "completed")
        self.assertEqual(disp2["retry_of"], d1)
        self.assertEqual(disp2["task_dir"], d1_task_dir)
        self.assertEqual(disp2["retry_chain"], [d1, d2])
        self.assertIsNotNone(disp2["receipt"])
        self.assertEqual(disp2["receipt"]["outcome"], "succeeded")
        self.assertIn(f"retry_of={d1}", result_file.read_text(encoding="utf-8"))

        # Both settled workers can now be released
        self._run_mao("worker", "release", w1)
        self._run_mao("worker", "release", w2)

    # ------------------------------------------------------------------
    # 5. Dry-run safety check via CLI
    # ------------------------------------------------------------------

    def test_e2e_dry_run_safety_check_without_db_mutation(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Dry Run Safety")
        assert run is not None
        run_id = run["run_id"]
        task_dir, brief, _ = self._write_brief("safe-check", "# Safe check brief\n")
        _, task, _, _ = self._run_mao(
            "task",
            "create",
            "--run",
            run_id,
            "--slug",
            "safe-check",
            "--brief",
            str(brief),
            "--task-dir",
            str(task_dir),
        )
        assert task is not None

        # Safe dry-run succeeds and does not mutate DB
        rc_ok, dry_res, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "claude",
            "--dry-run",
        )
        self.assertEqual(rc_ok, 0)
        assert dry_res is not None
        self.assertTrue(dry_res["dry_run"])
        spec = dry_res["launch_spec"]
        cmd = spec["exec_command"]
        self.assertEqual(cmd[0], "claude")
        self.assertIn("--permission-mode", cmd)
        self.assertEqual(cmd[cmd.index("--permission-mode") + 1], "dontAsk")
        self.assertIn("--allowedTools", cmd)
        self.assertIn("--disallowedTools", cmd)
        self.assertNotIn("--dangerously-skip-permissions", cmd)

        # Unsafe bypassPermissions without opt-in exits with code 7 (safety_violation)
        rc_bad, err_obj, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "claude",
            "--permission-mode",
            "bypassPermissions",
            "--dry-run",
            expect_ok=False,
        )
        self.assertEqual(rc_bad, 7)
        assert err_obj is not None
        self.assertEqual(err_obj["error"]["code"], "safety_violation")

        # Confirm zero DB mutations occurred (no dispatches, no workers, task still ready)
        _, dispatches, _, _ = self._run_mao("dispatch", "list", "--run", run_id)
        assert dispatches is not None
        self.assertEqual(dispatches["dispatches"], [])

        _, workers, _, _ = self._run_mao("worker", "list", "--run", run_id)
        assert workers is not None
        self.assertEqual(workers["workers"], [])

        _, task_after, _, _ = self._run_mao("task", "show", task["task_id"])
        assert task_after is not None
        self.assertEqual(task_after["status"], "ready")

    def test_e2e_worker_start_prompt_prefix_dry_run_and_validation(self) -> None:
        _, run, _, _ = self._run_mao("run", "create", "--name", "Prefix Run")
        assert run is not None
        task_dir, brief, _ = self._write_brief("prefixed", "# Prefixed task\n")
        _, task, _, _ = self._run_mao(
            "task",
            "create",
            "--run",
            run["run_id"],
            "--slug",
            "prefixed",
            "--brief",
            str(brief),
            "--task-dir",
            str(task_dir),
        )
        assert task is not None

        _, dry_agy, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "agy",
            "--prompt-prefix",
            "/boost",
            "--dry-run",
        )
        assert dry_agy is not None
        spec = dry_agy["launch_spec"]
        self.assertEqual(spec["prompt_prefix"], "/boost")
        self.assertTrue(spec["prompt"].startswith("/boost Read the task brief at "))
        self.assertEqual(spec["exec_command"][-1], spec["prompt"])

        # Blank --prompt-prefix rejected cleanly with exit code 2 (validation_error)
        rc_bad, err_bad, _, _ = self._run_mao(
            "worker",
            "start",
            "--task",
            task["task_id"],
            "--agent",
            "agy",
            "--prompt-prefix",
            "   ",
            "--dry-run",
            expect_ok=False,
        )
        self.assertEqual(rc_bad, 2)
        assert err_bad is not None
        self.assertEqual(err_bad["error"]["code"], "validation_error")


    def test_e2e_timeout_after_receipt_ingests_receipt(self) -> None:
        # Worker writes its receipt, then lingers past the hard timeout
        # (e.g. a coordinator session waiting on subagents). The receipt
        # must be ingested, not fenced out by a failed settlement.
        _, run, _, _ = self._run_mao("run", "create", "--name", "Timeout Receipt Run")
        assert run is not None
        run_id = run["run_id"]
        task_dir, brief, _ = self._write_brief("linger", "# Finish then linger\n")
        _, task, _, _ = self._run_mao(
            "task", "create", "--run", run_id, "--slug", "linger",
            "--brief", str(brief), "--task-dir", str(task_dir),
        )
        assert task is not None
        script = self._write_script(
            "receipt_then_sleep.sh",
            "#!/bin/sh\n"
            "printf '{\"dispatch_id\":\"%s\",\"outcome\":\"succeeded\","
            "\"summary\":\"done\",\"files_changed\":[],\"remaining_work\":\"\"}\\n' "
            "\"$MAO_DISPATCH_ID\" > \"$MAO_RECEIPT_FILE\"\n"
            "exec sleep 30\n",
        )
        _, st, _, _ = self._run_mao(
            "worker", "start", "--task", task["task_id"], "--agent", "generic",
            "--timeout", "2", "--stall-timeout", "30", "--wait",
            "--", "/bin/sh", str(script),
        )
        assert st is not None
        self.assertEqual(st["worker"]["status"], "timed_out")
        self.assertEqual(st["dispatch"]["status"], "completed")
        _, rcpt, _, _ = self._run_mao("receipt", "show", st["dispatch"]["dispatch_id"])
        assert rcpt is not None
        self.assertEqual(rcpt["outcome"], "succeeded")



if __name__ == "__main__":
    unittest.main()
