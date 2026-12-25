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
        self.assertEqual(dispatch["status"], "completed")
        task_dir = Path(dispatch["task_dir"])
        self.assertEqual(task_dir.parent, state_dir / "one")
        result_file = Path(dispatch["result_file"])
        self.assertEqual(result_file, task_dir / "result.md")
        self.assertIn("offline demo", result_file.read_text(encoding="utf-8"))
        dispatch_id = dispatch["dispatch_id"]
        receipt_file = Path(dispatch["receipt_file"])
        self.assertEqual(receipt_file, task_dir / f"{dispatch_id}.receipt.json")
        brief = (task_dir / "TASK.md").read_text(encoding="utf-8")
        self.assertIn(str(result_file), brief)
        self.assertIn(str(receipt_file), brief)
        self.assertEqual(json.loads(receipt_file.read_text(encoding="utf-8"))["dispatch_id"], dispatch_id)
        store = MaoStore(state_dir)
        receipt = store.get_receipt(dispatch_id)
        self.assertEqual(receipt["outcome"], "succeeded")
        self.assertEqual(receipt["verification_status"], "unverified")
        self.assertEqual(store.get_worker(dispatch_id)["status"], "exited")

        next_argv = shlex.split(dispatch["next_command"])
        notes_index = next_argv.index("--notes") + 1
        self.assertEqual(next_argv[notes_index], "<describe your independent verification>")
        self.assertNotIn("MAO_FINISH_NOTES", dispatch["next_command"])
        error = self._error(self._run(entry=next_argv), "validation_error")
        self.assertIn("Replace the --notes placeholder", error["message"])
        self.assertEqual(store.get_receipt(dispatch_id)["verification_status"], "unverified")
        next_argv[notes_index] = "Checked result and receipt"
        process = self._run(entry=next_argv)
        finished = self._json(process)
        self.assertEqual(finished, {
            "dispatch_id": dispatch_id, "task_id": dispatch["task_id"], "run_id": dispatch["run_id"],
            "verification_status": "verified", "worker_released": True,
            "run_completed": True, "result_file": str(result_file),
        })
        receipt = store.get_receipt(dispatch_id)
        task = store.get_task(dispatch["task_id"])
        worker = store.get_worker(dispatch_id)
        run = store.get_run(dispatch["run_id"])
        self.assertEqual(receipt["verification_notes"], "Checked result and receipt")
        self.assertEqual(task["verification_status"], "verified")
        self.assertEqual(worker["status"], "released")
        self.assertEqual(run["status"], "completed")

        result_file.unlink()
        self.assertEqual(self._json(self._finish(dispatch, "--status", "internal-only")), finished)
        self.assertEqual(store.get_receipt(dispatch_id), receipt)
        self.assertEqual(store.get_task(dispatch["task_id"]), task)
        self.assertEqual(store.get_worker(dispatch_id), worker)
        self.assertEqual(store.get_run(dispatch["run_id"]), run)

    @unittest.skipUnless(shutil.which("git"), "git is required to check ignore rules")
    def test_default_demo_artifacts_are_ignored_by_git(self) -> None:
        subprocess.run(["git", "init", "-q", str(self.cwd)], env=self.env, check=True, capture_output=True)
        shutil.copyfile(MAO.parents[1] / ".gitignore", self.cwd / ".gitignore")

        demo = self._run("dispatch", "one", "--demo")
        self.assertEqual(demo.returncode, 0, demo.stderr)
        state_dir = self.cwd / ".mao-one-demo"
        self.assertIn(f"State directory: {state_dir}", demo.stdout)
        receipt_files = list(state_dir.glob("one/*/*.receipt.json"))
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

    def test_finish_refuses_missing_empty_and_symlink_results(self) -> None:
        dispatch = self._demo()
        result = Path(dispatch["result_file"])
        result.unlink()
        self._error(self._finish(dispatch), "validation_error")
        result.touch()
        self._error(self._finish(dispatch), "validation_error")
        result.unlink()
        external = self.cwd / "external.md"
        external.write_text("Unrelated artifact\n", encoding="utf-8")
        result.symlink_to(external)
        self._error(self._finish(dispatch), "validation_error")
        store = MaoStore(dispatch["state_dir"])
        self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "unverified")
        self.assertEqual(store.get_worker(dispatch["dispatch_id"])["status"], "exited")

    def test_finish_refuses_symlinked_result_directories(self) -> None:
        for component in ("task_dir", "one"):
            with self.subTest(component=component):
                state_dir = self.cwd / component
                dispatch = self._demo("--state-dir", str(state_dir))
                task_dir = Path(dispatch["task_dir"])
                directory = task_dir if component == "task_dir" else task_dir.parent
                original = self.cwd / f"original-{component}"
                directory.rename(original)
                directory.symlink_to(original, target_is_directory=True)

                self._error(self._finish(dispatch), "validation_error")
                store = MaoStore(state_dir)
                self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_status"], "unverified")
                self.assertEqual(store.get_task(dispatch["task_id"])["verification_status"], "unverified")
                self.assertEqual(store.get_worker(dispatch["dispatch_id"])["status"], "exited")
                self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")

    def test_finish_replay_retries_run_completion_after_result_cleanup(self) -> None:
        dispatch = self._demo()
        with patch.dict(os.environ, self.env, clear=True):
            with patch.object(MaoStore, "complete_run", side_effect=ConflictError("Run has a blocker")):
                first = finish_dispatch(
                    Path(dispatch["state_dir"]), dispatch["dispatch_id"], status="verified", notes="First review",
                )
        self.assertEqual(first["verification_status"], "verified")
        self.assertTrue(first["worker_released"])
        self.assertFalse(first["run_completed"])

        Path(dispatch["result_file"]).unlink()
        replay = self._json(self._finish(dispatch, "--status", "internal-only"))
        self.assertEqual(replay, {**first, "run_completed": True})
        store = MaoStore(dispatch["state_dir"])
        self.assertEqual(store.get_receipt(dispatch["dispatch_id"])["verification_notes"], "First review")

    def test_finish_still_requires_result_after_separate_verification_and_release(self) -> None:
        dispatch = self._demo()
        store = MaoStore(dispatch["state_dir"])
        dispatch_id = dispatch["dispatch_id"]
        store.verify_receipt(dispatch_id, notes="Verified using the receipt command")
        store.release_worker(dispatch_id, mark_exit_confirmed=True)
        Path(dispatch["result_file"]).unlink()

        self._error(self._finish(dispatch), "validation_error")
        self.assertEqual(store.get_run(dispatch["run_id"])["status"], "active")

    def test_finish_serializes_two_callers_and_concurrent_worker_status(self) -> None:
        dispatch = self._demo()
        barrier = Barrier(3, timeout=10)

        def finish(status: str) -> dict:
            barrier.wait()
            return self._json(self._finish(dispatch, "--status", status, notes=f"Evidence for {status}"))

        def worker_status() -> dict:
            barrier.wait()
            return self._json(self._run(
                "--state-dir", dispatch["state_dir"], "worker", "status", dispatch["dispatch_id"], "--json",
            ))

        with ThreadPoolExecutor(max_workers=3) as pool:
            first = pool.submit(finish, "verified")
            second = pool.submit(finish, "internal-only")
            worker = pool.submit(worker_status)
            result = first.result()
            self.assertEqual(second.result(), result)
            self.assertIn(worker.result()["worker"]["status"], ("exited", "released"))

        store = MaoStore(dispatch["state_dir"])
        receipt = store.get_receipt(dispatch["dispatch_id"])
        self.assertIn(result["verification_status"], ("verified", "internal-only"))
        self.assertEqual(receipt["verification_status"], result["verification_status"])
        self.assertEqual(receipt["verification_notes"], f"Evidence for {result['verification_status']}")
        self.assertTrue(result["worker_released"])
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

    def test_live_worker_with_success_receipt_cannot_be_finished(self) -> None:
        task_text = self.cwd / "brief input.txt"
        task_text.write_text("Check that a live worker can't be signed off.\n", encoding="utf-8")
        script = self.cwd / "live worker.py"
        script.write_text("import time\ntime.sleep(25)\n", encoding="utf-8")
        dispatch = self._json(self._run(
            "dispatch", "one", "--agent", "generic", "--text-file", str(task_text),
            "--cmd", sys.executable, str(script),
            "--timeout", "30", "--json",
        ))
        self.addCleanup(self._run, "--state-dir", dispatch["state_dir"], "worker", "stop", dispatch["dispatch_id"])
        self.assertEqual(dispatch["status"], "running")
        self.assertIn("worker status", dispatch["next_command"])
        expected_receipt = Path(dispatch["task_dir"]) / f"{dispatch['dispatch_id']}.receipt.json"
        self.assertEqual(Path(dispatch["receipt_file"]), expected_receipt)
        self.assertFalse(expected_receipt.exists())
        self.assertIn(task_text.read_text().strip(), (Path(dispatch["task_dir"]) / "TASK.md").read_text())
        Path(dispatch["result_file"]).write_text("Candidate result\n", encoding="utf-8")
        store = MaoStore(dispatch["state_dir"])
        store.record_receipt(dispatch["dispatch_id"], "succeeded", "Receipt recorded before exit")
        error = self._error(self._finish(dispatch), "conflict")
        self.assertEqual(error["details"]["liveness"], "live")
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
        self.assertEqual(dispatch["status"], "completed")
        self.assertEqual(len(store.list_dispatches()), 1)
        self.assertEqual(len(store.list_workers()), 1)

    def test_request_id_replays_after_interrupt_during_wait(self) -> None:
        state_dir = self.cwd / "interrupted state"
        with patch("mao.one.WorkerManager.wait_worker", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                dispatch_one(
                    state_dir, agent="generic", text="Work", demo=False, slug="generic",
                    model=None, effort=None, command=[sys.executable, "-c", "pass"],
                    timeout=20, stall_timeout=DEFAULT_STALL_TIMEOUT_SEC, request_id="interrupted", wait=True,
                )
        store = MaoStore(state_dir)
        worker = store.list_workers()[0]
        replay = self._json(self._run(
            "--state-dir", str(state_dir), "dispatch", "one", "--agent", "generic", "--text", "Work",
            "--cmd", sys.executable, "--cmd=-c", "--cmd=pass", "--timeout", "20", "--wait",
            "--request-id", "interrupted", "--json",
        ))
        self.assertEqual(replay["dispatch_id"], worker["dispatch_id"])
        self.assertEqual(len(store.list_workers()), 1)
        self.assertEqual(replay["status"], "unverified")
        self.assertIn("worker read", replay["next_command"])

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
        self.assertEqual(replay["status"], "completed")
        for key in ("dispatch_id", "run_id", "task_id", "task_dir"):
            self.assertEqual(replay[key], prepared[key])
        for fetch in (store.list_runs, store.list_tasks, store.list_dispatches, store.list_workers):
            self.assertEqual(len(fetch()), 1)

    def test_request_id_reconciles_registered_worker_after_interruption_before_supervisor_spawn(self) -> None:
        state_dir = self.cwd / "registered state"
        options = dict(
            agent="generic", text="Work", demo=False, slug="generic", model=None, effort=None,
            command=[sys.executable, "-c", "pass"], timeout=20,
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
            "dispatch", "one", "--agent", "generic", "--text", "Test timeout", "--cmd", sys.executable,
            "--cmd=-c", "--cmd=import time; time.sleep(20)", "--timeout", "1", "--wait", "--json",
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
        for agent in ("claude", "agy", "generic"):
            with self.subTest(agent=agent):
                cmd = ("--cmd", "missing-executable") if agent == "generic" else ()
                error = self._error(self._run(
                    "dispatch", "one", "--agent", agent, "--text", "Work", *cmd, "--json",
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

    def test_generic_cmd_help_describes_caller_permissions_and_adapter_rejects_explicit_skip_flag(self) -> None:
        help_text = self._run("dispatch", "one", "--help")
        self.assertEqual(help_text.returncode, 0, help_text.stderr)
        self.assertIn("the caller's OS permissions", " ".join(help_text.stdout.split()))
        self._error(self._run(
            "dispatch", "one", "--agent", "generic", "--text", "Work", "--cmd", sys.executable,
            "--cmd=--dangerously-skip-permissions", "--json",
        ), "safety_violation")


if __name__ == "__main__":
    unittest.main()
