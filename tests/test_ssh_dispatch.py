"""Exercise SSH dispatch identity, exit fences, and settlement replay."""

from __future__ import annotations

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from unittest.mock import patch

from mao.db import MaoStore
from mao.errors import ConflictError
from tests.test_general_routing import RoutingTest
from tests.test_outcome_routing import FIXTURE


class ManagedSSHTest(RoutingTest):
    def setUp(self):
        super().setUp()
        self.root = self.root.resolve()
        self.remote_root = self.root / "executor"
        self.gate = self.root / "worker-gate"
        self.cli_path = Path(__file__).resolve().parents[1] / "bin" / "mao"
        fixtures = self.root / "bin"
        fixtures.mkdir()
        binary = fixtures / "codex"
        binary.write_text(
            f"#!{sys.executable}\nimport time\nfrom pathlib import Path\n"
            f"while not Path({str(self.gate)!r}).exists():\n    time.sleep(0.05)\n" + FIXTURE,
            encoding="utf-8",
        )
        binary.chmod(0o700)
        self.executor_env = {key: value for key, value in os.environ.items() if not key.startswith("MAO_")}
        self.executor_env["PATH"] = str(fixtures) + os.pathsep + os.environ["PATH"]
        self.addCleanup(self.gate.touch)
        self.transport_loss = None
        self.redirect_execution = None
        self.run_command = subprocess.run
        transport = patch("mao.ssh_dispatch.subprocess.run", side_effect=self._transport)
        transport.start()
        self.addCleanup(transport.stop)
        self.store = MaoStore(self.state)

    def _transport(self, argv, **kwargs):
        if argv[0] != "ssh":
            return self.run_command(argv, **kwargs)
        request = json.loads(kwargs["input"])
        command = shlex.split(argv[-1])
        if self.redirect_execution is not None:
            command[command.index("--remote-root") + 1] = str(self.redirect_execution)
        result = self.run_command(command, env=self.executor_env, **kwargs)
        if request["operation"] == self.transport_loss and result.returncode == 0:
            self.transport_loss = None
            return subprocess.CompletedProcess(argv, 255, b"", b"connection lost")
        return result

    def _dag(self):
        root = self.root / "task"
        root.mkdir()
        brief = root / "TASK.md"
        brief.write_text("Write a report from this fixture.\n", encoding="utf-8")
        child_brief = self.root / "downstream.md"
        child_brief.write_text("Use the verified report.\n", encoding="utf-8")
        self.store.create_run("SSH run", run_id="central-run")
        task = self.store.create_task("central-run", "report", str(brief))
        downstream = self.store.create_task("central-run", "downstream", str(child_brief),
                                            depends_on=[task["task_id"]])
        spec = self.cli("task", "profile", "render", "report", "--workspace-id", "report-workspace")
        self.store.set_task_spec(task["task_id"], spec)
        return task["task_id"], downstream["task_id"]

    def _start(self, task_id, request_id, *, code=0):
        return self.cli("dispatch", "ssh", "--task", task_id, "--host", "fixture",
                        "--remote-root", str(self.remote_root), "--remote-mao", str(self.cli_path),
                        "--agent", "codex", "--timeout", "30", "--request-id", request_id, code=code)

    def _wait_for_executor_exit(self, dispatch_id):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status = self.cli("worker", "status", dispatch_id)
            if status["worker"]["exit_confirmed_at"] and status["liveness"] == "exited":
                return status["worker"]
            time.sleep(0.1)
        self.fail("SSH execution host did not confirm worker exit")

    def test_reply_loss_replays_one_worker_and_one_sealed_report(self):
        task_id, downstream = self._dag()
        self.transport_loss = "start"
        lost = self._start(task_id, "report-start", code=6)
        dispatch_id = lost["details"]["dispatch_id"]
        self.assertEqual(lost["details"]["request_id"], "report-start")
        self.assertEqual(self.store.get_workspace("report-workspace")["claims"][0]["state"], "active")
        self._start(task_id, "second-start", code=5)
        self.cli("worker", "start", "--task", task_id,
                 "--agent", "codex", "--dispatch-id", dispatch_id, code=5)
        self.cli("dispatch", "reject", dispatch_id, "--reason", "Still active", code=5)
        with self.assertRaises(ConflictError):
            self.store.reject_dispatch(dispatch_id, reason="Local rejection cannot release remote work")
        self.assertEqual(self.store.get_task(downstream)["status"], "pending")

        self.redirect_execution = self.root / "incorrect-executor"
        self._start(task_id, "report-start", code=6)
        self.assertFalse(self.redirect_execution.exists())
        self.redirect_execution = None
        replay = self._start(task_id, "report-start")
        self.assertEqual(replay["dispatch_id"], dispatch_id)
        self.assertEqual(replay["worker"]["worker_id"], f"wrk-{dispatch_id}")
        self.gate.touch()
        self._wait_for_executor_exit(dispatch_id)
        self.cli("outcome", "ingest", dispatch_id)
        self.cli("outcome", "observe", dispatch_id)
        report = self.cli("dispatch", "report", dispatch_id)
        self.assertEqual(report["text"], "# Fixture report\n")
        shown = self.cli("outcome", "show", dispatch_id)
        self.cli("outcome", "review", dispatch_id, "--check", "review",
                 "--subject-digest", shown["subject_digest"], "--reviewer", "peer",
                 "--verdict", "pass", "--notes", "Verified the observed report")
        seal = self.cli("outcome", "show", dispatch_id)["candidate_seal"]
        self.cli("dispatch", "finish", dispatch_id, "--seal", "0" * 64, "--notes", "Checked report", code=5)
        self.transport_loss = "finish"
        finish = ("dispatch", "finish", dispatch_id, "--seal", seal, "--notes", "Checked report")
        self.cli(*finish, code=6)
        self.assertEqual(self.store.get_task(downstream)["status"], "pending")
        self.assertEqual(self.store.get_workspace("report-workspace")["claims"][0]["state"], "active")
        settled = self.cli(*finish)
        self.assertEqual(settled["seal"], seal)
        self.assertEqual(settled["workspace_claim"]["state"], "released")
        self.assertEqual(settled["unblocked_tasks"], [downstream])
        self.assertEqual(self.store.get_task(downstream)["status"], "ready")
        self.assertEqual(self.cli(*finish), settled)
        with patch("mao.ssh_dispatch._exchange", side_effect=AssertionError("Report already replicated")):
            self.assertEqual(self.cli("dispatch", "report", dispatch_id)["sha256"], report["sha256"])
        executor = MaoStore(self.remote_root / "attempts" / dispatch_id)
        self.assertEqual(len(executor.list_workers()), 1)
        self.assertEqual(executor.get_outcome(dispatch_id)["seal"], self.store.get_outcome(dispatch_id)["seal"])

    def test_lost_start_request_and_rejected_retry_use_distinct_attempts(self):
        task_id, downstream = self._dag()
        with patch("mao.ssh_dispatch.subprocess.run",
                   return_value=subprocess.CompletedProcess(["ssh"], 255, b"", b"connection lost")):
            lost = self._start(task_id, "first-attempt", code=6)
        dispatch_id = lost["details"]["dispatch_id"]
        self.assertEqual(self.cli("worker", "status", dispatch_id)["status"], "not_started")
        self._start(task_id, "new-request-too-soon", code=5)
        self.transport_loss = "prepare"
        self._start(task_id, "first-attempt", code=6)
        self.assertEqual(self.cli("worker", "status", dispatch_id)["status"], "prepared")
        self.assertEqual(self._start(task_id, "first-attempt")["dispatch_id"], dispatch_id)

        self.gate.touch()
        self._wait_for_executor_exit(dispatch_id)
        rejected = self.cli("dispatch", "reject", dispatch_id, "--reason", "Report did not meet scope")
        self.assertEqual(rejected["workspace_claim"]["state"], "released")
        self.assertEqual(self.store.get_task(downstream)["status"], "pending")
        second = self._start(task_id, "second-attempt")
        next_id = second["dispatch_id"]
        self.assertNotEqual(next_id, dispatch_id)
        self.assertEqual(self.store.get_dispatch(next_id)["retry_of"], dispatch_id)
        self.assertEqual({path.name for path in (self.remote_root / "attempts").iterdir()}, {dispatch_id, next_id})
        self._wait_for_executor_exit(next_id)
        self.cli("dispatch", "reject", next_id, "--reason", "Fixture cleanup")

    def test_ssh_web_search_forwarding_and_non_codex_rejection(self):
        task_id, _ = self._dag()
        self.cli("dispatch", "ssh", "--task", task_id, "--host", "fixture",
                 "--remote-root", str(self.remote_root), "--remote-mao", str(self.cli_path),
                 "--agent", "claude", "--web-search", "live", "--request-id", "ws-claude", code=2)
        started = self.cli("dispatch", "ssh", "--task", task_id, "--host", "fixture",
                           "--remote-root", str(self.remote_root), "--remote-mao", str(self.cli_path),
                           "--agent", "codex", "--web-search", "live", "--timeout", "30",
                           "--request-id", "ws-codex")
        dispatch_id = started["dispatch_id"]
        executor = MaoStore(self.remote_root / "attempts" / dispatch_id)
        launch = executor.get_worker_launch_spec(f"wrk-{dispatch_id}")
        self.assertEqual(launch["web_search"], "live")
        self.assertEqual(launch["exec_command"][launch["exec_command"].index("--web-search") + 1], "live")
        self.gate.touch()
        self._wait_for_executor_exit(dispatch_id)
        self.cli("dispatch", "reject", dispatch_id, "--reason", "Fixture cleanup")
