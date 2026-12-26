from __future__ import annotations

import json
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from mao.db import MaoStore
from mao.errors import ConflictError
from mao.models import DEFAULT_STALL_TIMEOUT_SEC
from mao.one import dispatch_one, finish_dispatch


MAO = Path(__file__).resolve().parents[1] / "bin" / "mao"
WORKER_MARKERS = ("MAO_DISPATCH_ID", "MAO_LAUNCH_TOKEN", "MAO_TASK_ID")


class DispatchOneTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.cwd = Path(temp.name).resolve()
        self.env = os.environ.copy()
        for key in (*WORKER_MARKERS, "MAO_STATE_DIR", "PYTHONPATH"):
            self.env.pop(key, None)

    def _run(
        self, *args: str, env: dict[str, str] | None = None, entry: list[str] | None = None,
    ) -> subprocess.CompletedProcess:
        return subprocess.run(
            [*(entry or [sys.executable, str(MAO)]), *args], cwd=self.cwd,
            env={**self.env, **(env or {})}, text=True, capture_output=True, timeout=60,
        )

    def _json(self, process: subprocess.CompletedProcess) -> dict:
        self.assertEqual(process.returncode, 0, process.stderr)
        return json.loads(process.stdout)

    def _error(self, process: subprocess.CompletedProcess, code: str) -> dict:
        self.assertNotEqual(process.returncode, 0, process.stdout)
        self.assertEqual(process.stdout, "")
        error = json.loads(process.stderr)["error"]
        self.assertEqual(error["code"], code, error)
        return error

    def _demo(self, *args: str) -> dict:
        return self._json(self._run("dispatch", "one", "--demo", *args, "--json"))

    def _finish(self, dispatch: dict, *args: str, notes: str = "Reviewed the artifact", env=None):
        return self._run(
            "--state-dir", str(dispatch["state_dir"]), "dispatch", "finish", dispatch["dispatch_id"],
            "--notes", notes, *args, "--json", env=env,
        )

    def _manual_dispatch(self, store: MaoStore, slug: str, outcome: str | None, *, multi=False) -> dict:
        run = store.create_run(slug)
        result = self.cwd / f"{slug}.md"
        result.write_text("Independent result\n", encoding="utf-8")
        task = store.create_task(run["run_id"], slug, str(result), result_file=str(result))
        if multi:
            store.create_task(run["run_id"], "other", str(result))
        dispatch = store.create_dispatch(task["task_id"])
        if outcome:
            store.record_receipt(dispatch["dispatch_id"], outcome, "Worker reported its outcome")
        return {**dispatch, "state_dir": str(store.state_dir), "result_file": str(result)}

    def test_version_and_capability_do_not_open_state(self) -> None:
        expected = {"name": "mao", "version": "0.3.1",
                    "capabilities": ["one-v1", "one-v2", "workflow-v1", "workflow-live-v1", "workflow-auto-v1"]}
        for options in (("--version", "--json"), ("--json", "--version")):
            with self.subTest(options=options):
                self.assertEqual(self._json(self._run(*options)), expected)
        self.assertEqual(self._run("--version").stdout, "mao 0.3.1\n")
        self.assertEqual(list(self.cwd.iterdir()), [])

    def test_demo_receipt_and_finish_closed_loop(self) -> None:
        user_state = self.cwd / ".mao"
        user_state.mkdir()
        dispatch = self._json(self._run(
            "dispatch", "one", "--demo", "--json", env={"MAO_STATE_DIR": str(user_state)},
        ))
        state_dir = self.cwd / ".mao-one-demo"
        self.assertEqual(Path(dispatch["state_dir"]), state_dir)
        self.assertEqual(list(user_state.iterdir()), [])
        self.assertEqual(dispatch["agent"], "generic")
        self.assertEqual(dispatch["protocol"], "outcome-v2")
        self.assertEqual(dispatch["profile"], "report")
        self.assertEqual(dispatch["status"], "unverified")
        task_dir = Path(dispatch["task_dir"])
        self.assertEqual(task_dir.parent, state_dir / "one")
        result_file = Path(dispatch["result_file"])
        self.assertEqual(result_file, task_dir / "result.md")
        self.assertIn("offline demo", result_file.read_text(encoding="utf-8"))
        dispatch_id = dispatch["dispatch_id"]
        receipt_file = Path(dispatch["receipt_file"])
        self.assertEqual(receipt_file.parent, state_dir / "protocols" / dispatch_id)
        outcome_file = Path(dispatch["outcome_file"])
        self.assertEqual(outcome_file.parent, task_dir)
        self.assertNotEqual(outcome_file, result_file)
        brief = (task_dir / "TASK.md").read_text(encoding="utf-8")
        for path in (result_file, receipt_file, outcome_file):
            self.assertIn(str(path), brief)
        self.assertEqual(json.loads(receipt_file.read_text(encoding="utf-8"))["dispatch_id"], dispatch_id)
        store = MaoStore(state_dir)
        receipt = store.get_receipt(dispatch_id)
        self.assertEqual(receipt["outcome"], "succeeded")
        self.assertEqual(receipt["verification_status"], "unverified")
        self.assertEqual(store.get_worker(dispatch_id)["status"], "exited")
        self._error(self._finish(dispatch, "--seal", "0" * 64), "blocked")
        self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")

        self.assertIn("outcome ingest", dispatch["next_command"])
        self.assertEqual(self._json(self._run(entry=shlex.split(dispatch["next_command"])))["state"], "pending")
        seal = self._review_demo(dispatch, ingest=False)
        finished = self._json(self._finish(dispatch, "--seal", seal))
        self.assertTrue(finished["run_completed"])
        self.assertEqual(finished["workspace_claim"]["state"], "released")
        self.assertEqual(store.get_outcome(dispatch_id)["state"], "sealed")
        self.assertEqual(store.get_task(dispatch["task_id"])["verification_status"], "verified")
        self.assertEqual(store.get_run(dispatch["run_id"])["status"], "completed")
        self.assertEqual(self._json(self._finish(dispatch, "--seal", seal)), finished)

    def _review_demo(self, dispatch, *, ingest=True):
        prefix = ("--state-dir", dispatch["state_dir"], "outcome")
        key = dispatch["dispatch_id"]
        if ingest:
            self._json(self._run(*prefix, "ingest", key, "--json"))
        self._json(self._run(*prefix, "observe", key, "--json"))
        shown = self._json(self._run(*prefix, "show", key, "--json"))
        self._json(self._run(*prefix, "review", key, "--check", "review", "--reviewer", "fixture-peer",
                             "--subject-digest", shown["subject_digest"], "--verdict", "pass",
                             "--notes", "Compared demo report against the expected output", "--json"))
        return self._json(self._run(*prefix, "show", key, "--json"))["candidate_seal"]

    @unittest.skipUnless(shutil.which("git"), "git is required to check ignore rules")
    def test_default_demo_artifacts_are_ignored_by_git(self) -> None:
        subprocess.run(["git", "init", "-q", str(self.cwd)], env=self.env, check=True, capture_output=True)
        shutil.copyfile(MAO.parents[1] / ".gitignore", self.cwd / ".gitignore")

        demo = self._run("dispatch", "one", "--demo")
        self.assertEqual(demo.returncode, 0, demo.stderr)
        state_dir = self.cwd / ".mao-one-demo"
        self.assertIn(f"State directory: {state_dir}", demo.stdout)
        receipt_files = list(state_dir.glob("protocols/*/*.receipt.json"))
        self.assertEqual(len(receipt_files), 1)
        self.assertIn(f"Receipt: {receipt_files[0]}", demo.stdout)

        git_status = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=all", "--", ".mao-one-demo/"],
            cwd=self.cwd, env=self.env, check=True, text=True, capture_output=True,
        )
        self.assertEqual(git_status.stdout, "")

    def test_finish_rejects_each_worker_marker_even_if_empty(self) -> None:
        dispatch = self._demo()
        for marker in WORKER_MARKERS:
            with self.subTest(marker=marker):
                self._error(self._finish(dispatch, env={marker: ""}), "safety_violation")
        store = MaoStore(dispatch["state_dir"])
        self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "unverified")
        self.assertEqual(store.get_worker(dispatch["dispatch_id"])["status"], "exited")
        self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")

    def test_finish_requires_successful_receipt_and_notes(self) -> None:
        store = MaoStore(self.cwd / "state")
        self._error(self._finish({"state_dir": store.state_dir, "dispatch_id": "wrong"}), "not_found")
        missing = self._manual_dispatch(store, "no-receipt", None)
        failed = self._manual_dispatch(store, "failed-receipt", "failed")
        self._error(self._finish(missing), "conflict")
        self._error(self._finish(failed), "conflict")
        manual = self._manual_dispatch(store, "succeeded-receipt", "succeeded")
        self._error(self._finish(manual, notes=" \t"), "validation_error")
        for dispatch in (missing, failed, manual):
            self.assertEqual(store.get_task(dispatch["task_id"])["verification_status"], "unverified")
            self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")
        self.assertEqual(store.get_receipt(failed["dispatch_id"])["verification_status"], "unverified")

    def test_finish_refuses_changed_result_and_symlink_substitution(self) -> None:
        for replacement in ("missing", "empty", "symlink", "directory"):
            with self.subTest(replacement=replacement):
                dispatch = self._demo()
                seal = self._review_demo(dispatch)
                result = Path(dispatch["result_file"])
                result.unlink()
                if replacement == "empty":
                    result.touch()
                elif replacement == "directory":
                    result.mkdir()
                elif replacement == "symlink":
                    external = self.cwd / "external.md"
                    external.write_text("Unrelated artifact\n", encoding="utf-8")
                    result.symlink_to(external)
                process = self._finish(dispatch, "--seal", seal)
                self.assertNotEqual(process.returncode, 0, process.stdout)
                store = MaoStore(dispatch["state_dir"])
                self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")
                self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "unverified")

    def test_finish_refuses_symlinked_workspace(self) -> None:
        dispatch = self._demo()
        seal = self._review_demo(dispatch)
        task_dir = Path(dispatch["task_dir"])
        original = self.cwd / "original-task"
        task_dir.rename(original)
        task_dir.symlink_to(original, target_is_directory=True)
        process = self._finish(dispatch, "--seal", seal)
        self.assertNotEqual(process.returncode, 0, process.stdout)
        self.assertEqual(MaoStore(dispatch["state_dir"]).get_run(dispatch["run_id"])["status"], "active")

    def test_finish_replay_retries_run_completion_after_result_cleanup(self) -> None:
        dispatch = self._demo()
        seal = self._review_demo(dispatch)
        with patch.dict(os.environ, self.env, clear=True):
            with patch.object(MaoStore, "complete_run", side_effect=ConflictError("Run has a blocker")):
                first = finish_dispatch(
                    Path(dispatch["state_dir"]), dispatch["dispatch_id"], status="verified", notes="First review", seal=seal,
                )
        self.assertEqual(first["workspace_claim"]["state"], "released")
        self.assertFalse(first["run_completed"])

        Path(dispatch["result_file"]).unlink()
        replay = self._json(self._finish(dispatch, "--seal", seal, notes="First review"))
        self.assertTrue(replay["run_completed"])
        self.assertEqual(replay["dispatch_id"], first["dispatch_id"])

    def test_finish_serializes_two_callers_and_concurrent_worker_status(self) -> None:
        dispatch = self._demo()
        seal = self._review_demo(dispatch)
        barrier = Barrier(3, timeout=10)

        def finish() -> dict:
            barrier.wait()
            return self._json(self._finish(dispatch, "--seal", seal))

        def worker_status() -> dict:
            barrier.wait()
            return self._json(self._run(
                "--state-dir", dispatch["state_dir"], "worker", "status", dispatch["dispatch_id"], "--json",
            ))

        with ThreadPoolExecutor(max_workers=3) as pool:
            first = pool.submit(finish)
            second = pool.submit(finish)
            worker = pool.submit(worker_status)
            result = first.result()
            self.assertEqual(second.result(), result)
            self.assertIn(worker.result()["worker"]["status"], ("exited", "released"))
        self.assertEqual(result["workspace_claim"]["state"], "released")
        self.assertTrue(result["run_completed"])

    def test_finish_internal_only_for_manual_dispatch_keeps_multi_task_run_open(self) -> None:
        store = MaoStore(self.cwd / "state")
        dispatch = self._manual_dispatch(store, "manual", "succeeded", multi=True)
        finished = self._json(self._finish(dispatch, "--status", "internal-only"))
        self.assertEqual(finished["verification_status"], "internal-only")
        self.assertFalse(finished["worker_released"])
        self.assertFalse(finished["run_completed"])
        self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "internal-only")
        self.assertEqual(store.get_task(dispatch["task_id"])["verification_status"], "internal-only")
        Path(dispatch["result_file"]).unlink()
        self.assertEqual(self._json(self._finish(dispatch)), finished)

    def test_finish_expands_local_tilde_and_respects_registered_relative_result_paths(self) -> None:
        state_dir = self.cwd / "manual-state"
        store = MaoStore(state_dir)
        env = {"HOME": str(self.cwd)}
        coordinator_dir = self.cwd / "coordinator"
        coordinator_dir.mkdir()
        for slug, result_arg in (("tilde", "~/tilde.md"), ("relative", "relative.md")):
            with self.subTest(result_arg=result_arg):
                run = store.create_run(slug)
                result = self.cwd / f"{slug}.md"
                result.write_text("Independent result\n", encoding="utf-8")
                task = self._json(self._run(
                    "--state-dir", str(state_dir), "task", "create", "--run", run["run_id"],
                    "--slug", slug, "--brief", result_arg, "--result-file", result_arg, "--json", env=env,
                ))
                dispatch = store.create_dispatch(task["task_id"])
                store.record_receipt(dispatch["dispatch_id"], "succeeded", "Manual completion")
                with patch.object(self, "cwd", coordinator_dir):
                    finished = self._json(self._finish({**dispatch, "state_dir": state_dir}, env=env))
                self.assertEqual(finished["result_file"], str(result))
                self.assertTrue(finished["run_completed"])
                self.assertFalse(finished["worker_released"])

    def test_finish_refuses_manual_dispatch_without_end_time(self) -> None:
        store = MaoStore(self.cwd / "manual-state")
        dispatch = self._manual_dispatch(store, "no-end-time", "succeeded")
        with store._connect(write=True) as conn:
            conn.execute("UPDATE dispatches SET ended_at = NULL WHERE dispatch_id = ?", (dispatch["dispatch_id"],))

        error = self._error(self._finish(dispatch), "conflict")
        self.assertIn("with an end time", error["message"])
        self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "unverified")
        self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")

    def _sleeping_adapter(self) -> Path:
        binary = self.cwd / "fixture-codex"
        binary.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(25)\n", encoding="utf-8")
        binary.chmod(0o700)
        return binary

    def test_live_worker_with_success_receipt_cannot_be_finished(self) -> None:
        task_text = self.cwd / "brief input.txt"
        task_text.write_text("Check that a live worker can't be signed off.\n", encoding="utf-8")
        dispatch = self._json(self._run(
            "dispatch", "one", "--agent", "codex", "--binary", str(self._sleeping_adapter()),
            "--text-file", str(task_text), "--timeout", "30", "--json",
        ))
        self.addCleanup(self._run, "--state-dir", dispatch["state_dir"], "worker", "stop", dispatch["dispatch_id"])
        self.assertEqual(dispatch["status"], "running")
        self.assertIn("worker status", dispatch["next_command"])
        self.assertFalse(Path(dispatch["receipt_file"]).exists())
        self.assertIn(task_text.read_text().strip(), (Path(dispatch["task_dir"]) / "TASK.md").read_text())
        store = MaoStore(dispatch["state_dir"])
        spec = store.get_worker_launch_spec(f"wrk-{dispatch['dispatch_id']}")
        store.record_receipt(dispatch["dispatch_id"], "succeeded", "Receipt recorded before exit",
                             launch_token=spec["launch_token"])
        error = self._error(self._finish(dispatch, "--seal", "0" * 64), "conflict")
        self.assertIn("normal zero exit", error["message"])
        self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "unverified")

    def test_request_id_racing_replays_reuse_one_worker_and_reject_mismatch(self) -> None:
        args = ("dispatch", "one", "--demo", "--request-id", "demo-1", "--json")
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(lambda _: self._json(self._run(*args)), range(2)))
        dispatch = responses[0]
        self.assertEqual(responses[1], dispatch)
        self.assertEqual(self._json(self._run(*args)), dispatch)
        error = self._error(self._run(*args, "--timeout", "60"), "conflict")
        self.assertEqual(error["details"]["reason"], "request_mismatch")
        store = MaoStore(dispatch["state_dir"])
        for fetch in (store.list_runs, store.list_tasks, store.list_dispatches, store.list_workers):
            self.assertEqual(len(fetch()), 1)

    def test_dispatch_one_retries_transient_wal_lock_during_store_initialization(self) -> None:
        state_dir = self.cwd / "busy state"
        store = MaoStore(state_dir)
        with patch("mao.one.MaoStore", side_effect=[sqlite3.OperationalError("database is locked"), store]) as open_store:
            dispatch = dispatch_one(
                state_dir, agent="generic", text="Work", demo=True, slug="demo", model=None, effort=None,
                command=None, timeout=20, stall_timeout=DEFAULT_STALL_TIMEOUT_SEC, request_id="busy", wait=True,
            )
        self.assertEqual(open_store.call_count, 2)
        self.assertEqual(dispatch["status"], "unverified")
        self.assertEqual(len(store.list_dispatches()), 1)
        self.assertEqual(len(store.list_workers()), 1)

    def test_request_id_replays_after_interrupt_during_wait(self) -> None:
        state_dir = self.cwd / "interrupted state"
        with patch("mao.one.WorkerManager.wait_worker", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                dispatch_one(
                    state_dir, agent="generic", text="Run the offline MAO demo and write the fixed result and completion receipt.",
                    demo=True, slug="demo", model=None, effort=None, command=None,
                    timeout=20, stall_timeout=DEFAULT_STALL_TIMEOUT_SEC, request_id="interrupted", wait=True,
                )
        store = MaoStore(state_dir)
        worker = store.list_workers()[0]
        replay = self._demo("--state-dir", str(state_dir), "--timeout", "20", "--request-id", "interrupted")
        self.assertEqual(replay["dispatch_id"], worker["dispatch_id"])
        self.assertEqual(len(store.list_workers()), 1)
        self.assertEqual(replay["status"], "unverified")
        self.assertIn("outcome ingest", replay["next_command"])

    def test_request_id_replays_after_interrupt_before_worker_registration(self) -> None:
        state_dir = self.cwd / "prepared state"
        with patch("mao.one.WorkerManager.start_worker", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                dispatch_one(
                    state_dir, agent="generic", text="Run the offline MAO demo and write the fixed result and completion receipt.",
                    demo=True, slug="demo", model=None, effort=None, command=None,
                    timeout=20, stall_timeout=DEFAULT_STALL_TIMEOUT_SEC, request_id="prepared", wait=True,
                )
        store = MaoStore(state_dir)
        prepared = store.get_mutation_receipt("prepared")["response"]
        self.assertEqual(len(store.list_runs()), 1)
        self.assertEqual(len(store.list_tasks()), 1)
        self.assertEqual(store.list_dispatches(), [])
        self.assertEqual(store.list_workers(), [])

        replay = self._demo("--state-dir", str(state_dir), "--timeout", "20", "--request-id", "prepared")
        self.assertEqual(replay["status"], "unverified")
        for key in ("dispatch_id", "run_id", "task_id", "task_dir"):
            self.assertEqual(replay[key], prepared[key])
        for fetch in (store.list_runs, store.list_tasks, store.list_dispatches, store.list_workers):
            self.assertEqual(len(fetch()), 1)

    def test_request_id_reconciles_registered_worker_after_interruption_before_supervisor_spawn(self) -> None:
        state_dir = self.cwd / "registered state"
        options = dict(
            agent="generic", text="Work", demo=True, slug="demo", model=None, effort=None,
            command=None, timeout=20,
            stall_timeout=DEFAULT_STALL_TIMEOUT_SEC, request_id="registered", wait=True,
        )
        with patch("mao.worker.subprocess.Popen", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                dispatch_one(state_dir, **options)
        store = MaoStore(state_dir)
        [worker] = store.list_workers()
        self.assertEqual(worker["status"], "starting")
        self.assertIsNone(worker["supervisor_pid"])

        with patch("mao.worker._STARTUP_GRACE_SEC", 0):
            with patch("mao.one.WorkerManager.start_worker") as start:
                replay = dispatch_one(state_dir, **options)
                start.assert_not_called()
        self.assertEqual(replay["dispatch_id"], worker["dispatch_id"])
        self.assertEqual(replay["status"], "failed")
        self.assertIn("worker read", replay["next_command"])
        [settled] = store.list_workers()
        self.assertEqual(settled["worker_id"], worker["worker_id"])
        self.assertEqual(settled["termination_reason"], "startup_timeout")

    def test_timeout_returns_worker_read_hint(self) -> None:
        dispatch = self._json(self._run(
            "dispatch", "one", "--agent", "codex", "--binary", str(self._sleeping_adapter()),
            "--text", "Test timeout", "--timeout", "1", "--wait", "--json",
        ))
        self.assertEqual(dispatch["status"], "timed_out")
        self.assertIn("worker read", dispatch["next_command"])

    def test_symlink_entry_version_and_demo_with_explicit_state(self) -> None:
        link = self.cwd / "mao-link"
        link.symlink_to(MAO)
        self.assertEqual(self._run("--version", entry=[str(link)]).stdout, "mao 0.3.1\n")
        state = self.cwd / "state with spaces"
        dispatch = self._json(self._run(
            "dispatch", "one", "--demo", "--state-dir", str(state), "--json", entry=[str(link)],
        ))
        self.assertEqual(dispatch["state_dir"], str(state))
        self.assertIn(str(state), shlex.split(dispatch["next_command"]))
        self.assertEqual(MaoStore(state).get_receipt(dispatch["dispatch_id"])["outcome"], "succeeded")
        self.assertFalse((self.cwd / ".mao-one-demo").exists())

    def test_missing_binary_is_actionable_and_leaves_no_partial_run(self) -> None:
        empty_path = self.cwd / "empty-bin"
        empty_path.mkdir()
        for agent in ("claude", "agy", "codex"):
            with self.subTest(agent=agent):
                error = self._error(self._run(
                    "dispatch", "one", "--agent", agent, "--text", "Work", "--json",
                    env={"PATH": str(empty_path)},
                ), "validation_error")
                self.assertEqual(error["details"]["reason"], "missing_binary")
                self.assertIn("Install", error["details"]["next_step"])
                self.assertFalse((self.cwd / ".mao").exists())

        store = MaoStore(self.cwd / ".mao")
        self._error(self._run(
            "dispatch", "one", "--agent", "claude", "--text", "Work", "--request-id", "missing", "--json",
            env={"PATH": str(empty_path)},
        ), "validation_error")
        for fetch in (store.list_runs, store.list_tasks, store.list_dispatches, store.list_workers, store.list_mutation_receipts):
            self.assertEqual(fetch(), [])
        self.assertFalse((store.state_dir / "one").exists())

    def test_dispatch_one_parser_rejects_remote_permission_and_abbreviated_options(self) -> None:
        for flags in (("--host", "remote"), ("--permission-mode", "default"),
                      ("--dangerously-skip-permissions",), ("--time", "1")):
            with self.subTest(flags=flags):
                self._error(self._run("dispatch", "one", "--demo", *flags, "--json"), "usage_error")
        self._error(self._run("dispatch", "finish", "id", "--note", "x", "--json"), "usage_error")
        self.assertFalse((self.cwd / ".mao-one-demo").exists())

    def test_demo_rejects_launch_overrides_and_generic_cannot_get_demo_access(self) -> None:
        for flags in (("--profile", "report"), ("--binary", sys.executable)):
            with self.subTest(flags=flags):
                self._error(self._run("dispatch", "one", "--demo", *flags, "--json"), "validation_error")
        self._error(self._run("dispatch", "one", "--demo", "--protocol", "one-v1", "--json"), "usage_error")
        self._error(self._run("dispatch", "one", "--agent", "generic", "--text", "Run", "--json"), "usage_error")
        self.assertFalse((self.cwd / ".mao-one-demo").exists())
        self.assertFalse((self.cwd / ".mao").exists())


if __name__ == "__main__":
    unittest.main()
