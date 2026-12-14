"""Tests for Orca-aligned Tier-2 orchestration semantics: circuit breaker, abandon, liveness,
progress notes, question/reply threads, cursor-based worker read, idempotency, and CLI ergonomics.
"""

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
        env = os.environ.copy()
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


if __name__ == "__main__":
    unittest.main()
