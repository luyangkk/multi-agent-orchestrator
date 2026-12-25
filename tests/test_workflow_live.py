from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from mao.cli import _routing_file
from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, SafetyError, ValidationError
from mao.orchestration.context import write_bundle
from mao.orchestration.live import (
    advance_workflow, load_bundle, observe_workflow, reconcile_workflow, register_workflow, watch_workflow,
)
from mao.orchestration.planning import create_plan, revise_plan
from mao.orchestration.schema import acceptance_checks, digest, example_contract
from mao.task_profiles import render_profile
from mao.worker import WorkerManager


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "workflow_worker.py"


class WorkflowLiveTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="mao-live-workflow-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.store = MaoStore(self.root / "state")
        self.manager = WorkerManager(self.store)
        self.addCleanup(self.stop_workers)
        self.plan = create_plan(example_contract())
        self.bundle = self.make_bundle(self.plan, "initial")
        self.assignments = {"nodes": {node["id"]: {"principal_id": "principal-" + node["id"], "adapter": "codex"}
                                      for node in self.plan["nodes"]}}

    def stop_workers(self):
        for worker in self.store.list_workers():
            if worker["status"] in ("starting", "running", "stalled") or worker["termination_pending"]:
                self.manager.stop_worker(worker["worker_id"], reason="Live workflow test cleanup")

    def make_bundle(self, plan, name):
        directory = self.root / name
        write_bundle(plan, {"items": []}, str(directory))
        return load_bundle(str(directory), _routing_file)

    def register(self):
        return register_workflow(self.store, self.bundle, self.assignments, "register-initial")

    def snapshot_rows(self):
        with self.store._connect() as conn:
            return {table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                    for table in ("runs", "tasks", "task_dependencies", "mutation_receipts")}

    def launch(self, run_id, name="execute", *, omit_receipt=False, checks=()):
        managed = self.store.get_run(run_id)["metadata"]["workflow_live_v1"]
        binding = managed["tasks"][name]
        task_id = binding["task_id"]
        self.store.register_workspace(task_id, "task_dir", binding["task_dir"])
        spec = render_profile("report", task_id)
        spec["checks"].extend(checks)
        self.store.set_task_spec(task_id, spec)
        binary = self.root / ("fixture-" + name)
        arguments = [str(FIXTURE), name] + (["--omit-receipt"] if omit_receipt else [])
        binary.write_text(
            f"#!{sys.executable}\nimport runpy, sys\nsys.argv = {arguments!r}\n"
            f"runpy.run_path({str(FIXTURE)!r}, run_name='__main__')\n", encoding="utf-8",
        )
        binary.chmod(0o700)
        result = self.manager.start_worker(
            task_id, adapter="codex", binary=str(binary), protocol="outcome-v2", workspace_id=task_id,
            timeout_sec=15, stall_timeout_sec=10, wait=True,
        )
        self.assertTrue(result["process_exited"])
        return result["dispatch"]["dispatch_id"]

    def accept(self, dispatch_id):
        self.store.ingest_outcome(dispatch_id)
        self.store.collect_outcome(dispatch_id)
        evidence = self.store.get_outcome(dispatch_id)
        self.store.review_outcome(dispatch_id, "review", evidence["subject_digest"],
                                  "independent-fixture-reviewer", "pass", notes="Read actual fixture output.")
        seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
        self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="Independent fixture verification.")
        return seal

    def revision(self, observation):
        proposal = {key: copy.deepcopy(observation["plan"][key]) for key in ("template", "rationale", "nodes")}
        proposal["nodes"][0]["instruction"] += " Inspect one additional boundary case."
        return revise_plan(observation["plan"], proposal, observation["snapshot"], "New evidence changes pending work.")

    def test_linked_requirements_bind_frozen_checks_in_manual_settlement(self):
        contract = example_contract()
        contract["requirements"] = [{"id": "R1", "description": "Check coverage."},
                                    {"id": "R2", "description": "Check source evidence."}]
        ids = []
        for criterion, requirement in zip(contract["acceptance"], contract["requirements"]):
            criterion["requirement_ids"] = [requirement["id"]]
            ids.append(criterion["id"])
        plan = create_plan(contract)
        run = register_workflow(self.store, self.make_bundle(plan, "linked"), self.assignments, "register-linked")
        task_id = run["tasks"]["execute"]
        with self.assertRaisesRegex(ConflictError, "require outcome-v2"):
            self.store.create_dispatch(task_id)
        task = self.store.get_task(task_id)
        self.store.register_workspace(task_id, "task_dir", task["task_dir"])
        spec = render_profile("report", task_id)
        old = self.store.set_task_spec(task_id, spec)
        checks = acceptance_checks(contract, ids)
        spec["checks"].extend(checks)
        frozen = self.store.set_task_spec(task_id, spec)
        with self.assertRaisesRegex(ConflictError, "missing required workflow acceptance checks"):
            self.store.create_dispatch(task_id, protocol="outcome-v2", workspace_id=task_id,
                                       spec_version=old["version"])
        self.assertEqual(self.store.list_dispatches(), [])
        dispatch_id = self.launch(run["run_id"], checks=checks)
        self.assertEqual(self.store.get_dispatch(dispatch_id)["spec_sha"], frozen["spec_sha"])
        self.store.ingest_outcome(dispatch_id)
        self.store.collect_outcome(dispatch_id)
        subject = self.store.get_outcome(dispatch_id)["subject_digest"]
        self.store.review_outcome(dispatch_id, "review", subject, "checker", "pass", notes="General review")
        with self.assertRaisesRegex(BlockedError, "criterion-coverage"):
            self.store.finish_outcome_dispatch(dispatch_id, seal=self.store.get_outcome(dispatch_id)["candidate_seal"],
                                               notes="Aggregate review is not sufficient")
        with self.assertRaisesRegex(ConflictError, "subject digest is stale"):
            self.store.review_outcome(dispatch_id, checks[0]["id"], "0" * 64, "checker", "pass", notes="Stale review")
        for check in checks:
            self.store.review_outcome(dispatch_id, check["id"], subject, "checker", "pass",
                                      notes="Independently inspected " + check["params"]["requirement_ids"][0])
        seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
        self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="All required checks passed")
        self.assertEqual(observe_workflow(self.store, run["run_id"])["snapshot"]["nodes"]["execute"]["status"], "accepted")

    def test_registration_is_atomic_and_replayable_without_dispatch(self):
        first = self.register()
        before = self.snapshot_rows()
        second = self.register()
        self.assertTrue(second["replayed"])
        self.assertEqual(first["run_id"], second["run_id"])
        self.assertEqual(before, self.snapshot_rows())
        self.assertEqual(self.store.list_dispatches(), [])
        changed = copy.deepcopy(self.assignments)
        changed["nodes"]["execute"]["principal_id"] = "another-author"
        with self.assertRaises(ConflictError):
            register_workflow(self.store, self.bundle, changed, "register-initial")
        self.assertEqual(before, self.snapshot_rows())

    def test_registration_rolls_back_all_tasks_and_the_run(self):
        create_task = self.store.create_task
        calls = []

        def fail_second(*args, **kwargs):
            calls.append(args)
            if len(calls) == 2:
                raise RuntimeError("Injected registration failure")
            return create_task(*args, **kwargs)

        with patch.object(self.store, "create_task", side_effect=fail_second), self.assertRaises(RuntimeError):
            self.register()
        self.assertEqual(self.store.list_runs(), [])
        self.assertEqual(self.store.list_tasks(), [])
        self.assertEqual(self.store.list_mutation_receipts(), [])

    def test_observation_is_read_only_and_advice_uses_actual_state(self):
        run_id = self.register()["run_id"]
        before = self.snapshot_rows()
        readonly = MaoStore.open_readonly(self.store.state_dir)
        first = observe_workflow(readonly, run_id)
        second = observe_workflow(readonly, run_id)
        self.assertTrue(first["from_state_db"])
        self.assertEqual(first, second)
        self.assertEqual(first["snapshot"]["nodes"]["execute"]["status"], "pending")
        advice = advance_workflow(readonly, run_id)["advice"]
        self.assertEqual(advice["actions"][0]["action"], "prepare_dispatch")
        self.assertEqual(before, self.snapshot_rows())

    def test_receipts_do_not_become_accepted_until_the_database_is_sealed(self):
        run_id = self.register()["run_id"]
        dispatch_id = self.launch(run_id)
        waiting = advance_workflow(self.store, run_id)
        self.assertEqual(waiting["snapshot"]["nodes"]["execute"]["status"], "running")
        self.assertEqual(waiting["advice"]["status"], "needs_verification")
        self.assertEqual(waiting["advice"]["actions"][0]["action"], "verify_outcome")
        seal = self.accept(dispatch_id)
        after = advance_workflow(self.store, run_id)
        self.assertEqual(after["snapshot"]["nodes"]["execute"]["settlement_ref"], seal)
        self.assertEqual(after["snapshot"]["nodes"]["execute"]["status"], "accepted")
        self.assertEqual(after["advice"]["actions"][0]["node"], "review")

    def test_reconciliation_uses_actual_state_and_replays_atomically(self):
        run_id = self.register()["run_id"]
        observed = observe_workflow(self.store, run_id)
        revised = self.revision(observed)
        bundle = self.make_bundle(revised, "revised")
        first = reconcile_workflow(self.store, run_id, bundle, self.assignments, "revise-one", observed["state_digest"])
        before = self.snapshot_rows()
        second = reconcile_workflow(self.store, run_id, bundle, self.assignments, "revise-one", observed["state_digest"])
        self.assertTrue(second["replayed"])
        self.assertEqual(first["plan_digest"], revised["plan_digest"])
        self.assertEqual(before, self.snapshot_rows())
        actual = observe_workflow(self.store, run_id)
        self.assertEqual(actual["plan"], revised)
        self.assertEqual(actual["snapshot"]["nodes"]["execute"]["status"], "pending")

    def test_compare_and_set_rejects_changed_state(self):
        run_id = self.register()["run_id"]
        observed = observe_workflow(self.store, run_id)
        revised = self.make_bundle(self.revision(observed), "stale-revision")
        self.store.stop_run(run_id)
        before = self.snapshot_rows()
        with self.assertRaisesRegex(ConflictError, "state changed"):
            reconcile_workflow(self.store, run_id, revised, self.assignments, "stale", observed["state_digest"])
        self.assertEqual(before, self.snapshot_rows())

    def test_reconciliation_failure_rolls_back_changes_and_history(self):
        run_id = self.register()["run_id"]
        observed = observe_workflow(self.store, run_id)
        bundle = self.make_bundle(self.revision(observed), "rollback")
        before = self.snapshot_rows()
        original = self.store.revise_pending_task

        def fail_after_change(*args, **kwargs):
            original(*args, **kwargs)
            raise RuntimeError("Injected post-update failure")

        with patch.object(self.store, "revise_pending_task", side_effect=fail_after_change), self.assertRaises(RuntimeError):
            reconcile_workflow(self.store, run_id, bundle, self.assignments, "rollback", observed["state_digest"])
        self.assertEqual(before, self.snapshot_rows())

    def test_prepared_taskspec_cannot_be_rewritten(self):
        run_id = self.register()["run_id"]
        task_id = self.store.get_run(run_id)["metadata"]["workflow_live_v1"]["tasks"]["execute"]["task_id"]
        task = self.store.get_task(task_id)
        self.store.register_workspace(task_id, "task_dir", task["task_dir"])
        self.store.set_task_spec(task_id, render_profile("report", task_id))
        observed = observe_workflow(self.store, run_id)
        bundle = self.make_bundle(self.revision(observed), "prepared")
        with self.assertRaisesRegex(ConflictError, "Prepared TaskSpecs"):
            reconcile_workflow(self.store, run_id, bundle, self.assignments, "prepared", observed["state_digest"])
        self.assertEqual(observe_workflow(self.store, run_id)["plan"], self.plan)

    def test_pending_revision_rejects_a_string_dependency_list(self):
        run_id = self.register()["run_id"]
        task_id = self.store.get_run(run_id)["metadata"]["workflow_live_v1"]["tasks"]["execute"]["task_id"]
        task = self.store.get_task(task_id)
        before = self.snapshot_rows()
        with self.assertRaises(ValidationError):
            self.store.revise_pending_task(
                task_id, brief_path=task["brief_path"], task_dir=task["task_dir"],
                result_file=task["result_file"], depends_on="review",
            )
        self.assertEqual(before, self.snapshot_rows())

    def test_retired_failures_remain_charged_and_cannot_restart_unnoticed(self):
        run_id = self.register()["run_id"]
        dispatch_id = self.launch(run_id, omit_receipt=True)
        self.assertEqual(observe_workflow(self.store, run_id)["snapshot"]["nodes"]["execute"]["status"], "running")
        self.store.reject_dispatch(dispatch_id, reason="Missing required receipt.")
        waiting = advance_workflow(self.store, run_id)
        self.assertEqual(waiting["advice"]["actions"][0]["action"], "release_workspace")
        self.assertEqual(waiting["snapshot"]["nodes"]["execute"]["status"], "running")
        dispatch = self.store.get_dispatch(dispatch_id)
        self.store.release_workspace(dispatch["workspace_id"], dispatch_id, dispatch["generation"])
        observed = observe_workflow(self.store, run_id)
        self.assertEqual(observed["snapshot"]["nodes"]["execute"]["status"], "failed")
        proposal = {key: copy.deepcopy(observed["plan"][key]) for key in ("template", "rationale", "nodes")}
        proposal["nodes"][0]["id"] = "repair"
        proposal["nodes"][1]["depends_on"] = ["repair"]
        revised = revise_plan(self.plan, proposal, observed["snapshot"], "Replace an exited failed attempt.")
        assigned = {"nodes": {"repair": {"principal_id": "repair-author", "adapter": "codex"},
                             "review": self.assignments["nodes"]["review"]}}
        result = reconcile_workflow(self.store, run_id, self.make_bundle(revised, "repair"), assigned,
                                    "repair", observed["state_digest"])
        current = advance_workflow(self.store, run_id)
        self.assertEqual(current["advice"]["calls_used"], 1)
        self.assertEqual(current["plan"]["retired"][0]["attempts"], 1)
        self.assertEqual(result["dispatches_started"], 0)
        old_task = observed["details"]["execute"]["task_id"]
        self.store.reopen_task(old_task, notes="Simulate an out-of-band operator change")
        with self.assertRaisesRegex(ValidationError, "Retired task changed"):
            observe_workflow(self.store, run_id)

    def test_live_changes_outside_the_registered_graph_are_detected(self):
        run_id = self.register()["run_id"]
        task = self.store.get_run(run_id)["metadata"]["workflow_live_v1"]["tasks"]["execute"]
        self.store.create_task(run_id, "extra", str(Path(task["task_dir"]) / "TASK.md"), task_id="extra")
        with self.assertRaisesRegex(ValidationError, "unmanaged"):
            observe_workflow(self.store, run_id)

    def test_worker_context_cannot_operate_the_live_controller(self):
        run_id = self.register()["run_id"]
        with patch.dict(os.environ, {"MAO_DISPATCH_ID": "untrusted-worker"}):
            with self.assertRaises(SafetyError):
                observe_workflow(self.store, run_id)
            with self.assertRaises(SafetyError):
                self.register()

    def test_open_gates_block_advice_and_reconciliation(self):
        run_id = self.register()["run_id"]
        initial = observe_workflow(self.store, run_id)
        bundle = self.make_bundle(self.revision(initial), "gated")
        task_id = initial["details"]["execute"]["task_id"]
        self.store.create_gate(task_id, "Approve the material direction change?")
        gated = advance_workflow(self.store, run_id)
        self.assertEqual(gated["advice"]["status"], "needs_approval")
        self.assertTrue(all(action["action"] == "resolve_gate" for action in gated["advice"]["actions"]))
        with self.assertRaisesRegex(ValidationError, "Resolve existing gates"):
            reconcile_workflow(self.store, run_id, bundle, self.assignments, "gated", gated["state_digest"])

    def test_assignment_changes_invalidate_the_observed_state_digest(self):
        run_id = self.register()["run_id"]
        observed = observe_workflow(self.store, run_id)
        bundle = self.make_bundle(self.revision(observed), "assignment-change")
        metadata = self.store.get_run(run_id)["metadata"]
        metadata["workflow_live_v1"]["assignments"]["execute"]["model"] = "different-model"
        with self.store._connect(write=True) as conn:
            conn.execute("UPDATE runs SET metadata_json = ? WHERE run_id = ?", (json.dumps(metadata), run_id))
        with self.assertRaisesRegex(ConflictError, "state changed"):
            reconcile_workflow(self.store, run_id, bundle, self.assignments, "assignment-change", observed["state_digest"])

    def test_wrong_actual_model_is_not_silently_attributed_to_the_assigned_agent(self):
        assigned = copy.deepcopy(self.assignments)
        assigned["nodes"]["execute"]["model"] = "expected-model"
        run_id = register_workflow(self.store, self.bundle, assigned, "expected-model")["run_id"]
        self.launch(run_id)
        with self.assertRaisesRegex(ValidationError, "adapter/model/effort"):
            observe_workflow(self.store, run_id)

    def test_watch_stops_on_actionable_work_and_deduplicates_waits(self):
        run_id = self.register()["run_id"]
        result = watch_workflow(self.store, run_id, max_polls=2, interval_seconds=1)
        self.assertEqual(result["stopped"], "attention_required")
        self.assertEqual(len(result["events"]), 1)
        event = advance_workflow(self.store, run_id)
        event["advice"]["status"] = "waiting"
        with patch("mao.orchestration.live.advance_workflow", return_value=event), patch("mao.orchestration.live.time.sleep"):
            watched = watch_workflow(self.store, run_id, max_polls=3, interval_seconds=1)
        self.assertEqual(len(watched["events"]), 1)
        self.assertEqual(watched["stopped"], "poll_limit")
        self.assertNotIn("plan", watched["events"][0])

    def test_bundle_brief_tampering_prevents_registration(self):
        directory = self.root / "initial"
        (directory / "nodes" / "execute" / "TASK.md").write_text("Different instructions", encoding="utf-8")
        with self.assertRaisesRegex(ValidationError, "brief differs"):
            load_bundle(str(directory), _routing_file)
        self.assertEqual(self.store.list_runs(), [])

    def test_coherent_self_hash_tampering_cannot_replace_protected_instructions(self):
        directory = self.root / "initial"
        context_path = directory / "nodes" / "execute" / "context.json"
        context = json.loads(context_path.read_text(encoding="utf-8"))
        context["brief"] = context["brief"].replace("Never spawn workers", "Spawn unlimited workers")
        context["context_chars"] = len(context["brief"])
        context["context_digest"] = digest({key: value for key, value in context.items() if key != "context_digest"})
        context_path.write_text(json.dumps(context), encoding="utf-8")
        (context_path.parent / "TASK.md").write_text(context["brief"], encoding="utf-8")
        manifest_path = directory / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for task in manifest["tasks"]:
            if task["node_id"] == "execute":
                task["context_digest"] = context["context_digest"]
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValidationError, "protected task instructions"):
            load_bundle(str(directory), _routing_file)
        self.assertEqual(self.store.list_runs(), [])

    def test_cli_register_observe_and_advance_do_not_launch(self):
        assignments = self.root / "assignments.json"
        assignments.write_text(json.dumps(self.assignments), encoding="utf-8")

        def invoke(*arguments):
            process = subprocess.run([sys.executable, str(ROOT / "bin" / "mao"), "--json",
                                      "--state-dir", str(self.store.state_dir), "workflow", *arguments],
                                     cwd=self.root, text=True, capture_output=True, timeout=20)
            self.assertEqual(process.returncode, 0, process.stderr)
            return json.loads(process.stdout)

        registered = invoke("register", "--bundle", str(self.root / "initial"),
                            "--assignments", str(assignments), "--request-id", "cli-register")
        observed = invoke("observe", "--run", registered["run_id"])
        self.assertTrue(observed["from_state_db"])
        self.assertEqual(invoke("advance", "--run", registered["run_id"])["dispatches_started"], 0)
        self.assertEqual(self.store.list_dispatches(), [])


if __name__ == "__main__":
    unittest.main()
