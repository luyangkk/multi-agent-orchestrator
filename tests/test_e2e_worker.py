"""End-to-end coverage for local worker starts and independent settlement."""

import sys

from mao.db import MaoStore
from mao.errors import ConflictError
from tests.dispatch_fixtures import freeze_report
from tests.test_general_routing import RoutingTest
from tests.test_outcome_routing import FIXTURE


class WorkerWorkflowTest(RoutingTest):
    def setUp(self):
        super().setUp()
        self.store = MaoStore(self.state)
        self.store.create_run("worker fixture", run_id="run")
        self.task = self._task("writer")
        self.binary = self.root / "fixture-codex"
        self.binary.write_text(f"#!{sys.executable}\n" + FIXTURE, encoding="utf-8")
        self.binary.chmod(0o700)

    def _task(self, name, depends_on=()):
        work = self.root / name
        work.mkdir()
        brief = work / "TASK.md"
        brief.write_text("Write the fixture report.\n", encoding="utf-8")
        task = self.store.create_task("run", name, str(brief), task_id=name,
                                      result_file=str(work / "result.md"), depends_on=list(depends_on))
        freeze_report(self.store, name)
        return task

    def _start_args(self, *options):
        return ("worker", "start", "--task", "writer", "--agent", "codex",
                "--binary", str(self.binary), *options)

    def _review(self, dispatch_id):
        self.cli("outcome", "ingest", dispatch_id)
        self.cli("outcome", "observe", dispatch_id)
        evidence = self.cli("outcome", "show", dispatch_id)
        self.cli("outcome", "review", dispatch_id, "--check", "review",
                 "--subject-digest", evidence["subject_digest"], "--reviewer", "fixture-reviewer",
                 "--verdict", "pass", "--notes", "Read the observed fixture report")
        return self.cli("outcome", "show", dispatch_id)["candidate_seal"]

    def test_default_worker_start_seals_and_unlocks_dag(self):
        self._task("dependent", ["writer"])
        args = self._start_args("--request-id", "worker-launch", "--wait")
        launch = self.cli(*args)
        dispatch_id = launch["dispatch"]["dispatch_id"]
        self.assertEqual(launch["dispatch"]["protocol"], "outcome-v2")
        self.assertEqual(self.cli(*args)["dispatch"]["dispatch_id"], dispatch_id)
        archived = self.store.get_receipt(dispatch_id)
        self.assertEqual(archived["verification_status"], "unverified")
        self.assertEqual(self.store.get_task("dependent")["status"], "pending")
        self.cli("receipt", "verify", dispatch_id, "--status", "verified", code=2)
        self.cli("task", "verify", "writer", "--status", "verified", code=2)
        self.assertEqual(self.store.get_task("dependent")["status"], "pending")
        seal = self._review(dispatch_id)
        accepted = self.cli("dispatch", "finish", dispatch_id, "--seal", seal, "--notes", "Accepted")
        self.assertEqual(accepted["workspace_claim"]["state"], "released")
        self.assertEqual(self.store.get_task("dependent")["status"], "ready")
        self.assertEqual(len(self.store.list_dispatches(task_id="writer")), 1)

    def test_existing_dispatch_reuses_frozen_task_spec(self):
        dispatch = self.cli("dispatch", "create", "--task", "writer", "--request-id", "prepare")
        self.assertEqual(dispatch["protocol"], "outcome-v2")
        spec = self.store.get_task_spec("writer")["spec"]
        spec["workspace"]["ref"] = "new-workspace"
        self.store.set_task_spec("writer", spec)
        result = self.cli(*self._start_args("--dispatch-id", dispatch["dispatch_id"], "--wait"))
        self.assertEqual(result["dispatch"]["spec_version"], dispatch["spec_version"])
        self.assertEqual(result["dispatch"]["workspace_id"], dispatch["workspace_id"])
        self.assertEqual(result["worker"]["exit_code"], 0)

    def test_removed_protocol_rejected_at_all_start_surfaces(self):
        self.cli("dispatch", "create", "--task", "writer", "--protocol", "one-v1", code=2)
        self.cli(*self._start_args("--protocol", "one-v1"), code=2)
        with self.assertRaisesRegex(ConflictError, "--state-dir"):
            self.store.create_dispatch("writer", protocol="one-v1")
        with self.assertRaisesRegex(ConflictError, "--state-dir"):
            self.store.start_dispatch_and_worker(
                "writer", protocol="one-v1", build_worker_kwargs=lambda _: self.fail("Old launch was invoked"),
            )
        self.assertEqual(self.store.list_dispatches(task_id="writer"), [])

    def test_missing_receipt_leaves_an_unverified_attempt(self):
        self.binary.write_text(f"#!{sys.executable}\nprint('no delivery')\n", encoding="utf-8")
        launch = self.cli(*self._start_args("--wait"))
        dispatch_id = launch["dispatch"]["dispatch_id"]
        self.assertFalse(self.store.has_receipt(dispatch_id))
        self.assertEqual(self.store.get_dispatch(dispatch_id)["status"], "unverified")
        self.cli("dispatch", "finish", dispatch_id, "--seal", "0" * 64, "--notes", "Premature", code=6)

    def test_receipt_does_not_prevent_hard_timeout(self):
        self.binary.write_text(f"#!{sys.executable}\n" + FIXTURE + "\nimport time\ntime.sleep(30)\n",
                               encoding="utf-8")
        launch = self.cli(*self._start_args("--timeout", "4", "--request-id", "deadline"))
        dispatch_id = launch["dispatch"]["dispatch_id"]
        waited = self.cli(*self._start_args("--timeout", "4", "--request-id", "deadline", "--wait"))
        self.assertEqual(waited["dispatch"]["dispatch_id"], dispatch_id)
        self.assertTrue(self.store.has_receipt(dispatch_id))
        self.assertEqual(waited["worker"]["status"], "timed_out")
        self.assertEqual(self.store.get_dispatch(dispatch_id)["status"], "unverified")

    def test_dry_run_keeps_frozen_state_and_does_not_create_dispatch(self):
        args = ("worker", "start", "--task", "writer", "--agent", "claude", "--dry-run")
        result = self.cli(*args, "--prompt-prefix", "/boost")
        self.assertTrue(result["dry_run"])
        self.assertTrue(result["launch_spec"]["prompt"].startswith("/boost"))
        self.assertEqual(self.store.list_dispatches(task_id="writer"), [])
        self.cli(*args, "--prompt-prefix", " ", code=2)
        self.cli(*args, "--dangerously-skip-permissions", code=2)
