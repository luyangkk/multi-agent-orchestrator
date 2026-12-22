from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, SafetyError
from mao.orchestration.context import build_context, write_bundle
from mao.orchestration.planning import ancestors, create_plan
from mao.orchestration.runtime import initial_snapshot, next_actions
from mao.orchestration.schema import digest, example_contract
from mao.orchestration.templates import instantiate
from mao.task_profiles import render_profile
from mao.worker import WorkerManager


FIXTURE = Path(__file__).resolve().parent / "fixtures" / "workflow_worker.py"


class WorkflowExecutionValidationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="mao-workflow-e2e-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.store = MaoStore(self.root / "state")
        self.manager = WorkerManager(self.store)
        self.addCleanup(self.stop_workers)

    def stop_workers(self):
        for worker in self.store.list_workers():
            if worker["status"] in ("starting", "running", "stalled") or worker["termination_pending"]:
                self.manager.stop_worker(worker["worker_id"], reason="Workflow validation cleanup")

    def prepare(self, template):
        contract = example_contract()
        contract["request"] = "Validate an offline worker's digest of its assigned task brief."
        contract["goal"] = "Check worker execution, independent observation, and sealed acceptance."
        contract["acceptance"] = [{"id": "digest", "description": "The result must contain the actual SHA-256 of TASK.md."}]
        plan = create_plan(contract, {
            "template": template, "rationale": "Exercise the complete offline protocol.",
            "nodes": instantiate(template, contract),
        })
        bundle = write_bundle(plan, {"items": []}, str(self.root / template))
        self.store.create_run(template, contract["goal"], run_id=bundle["run_id"])
        tasks = {task["node_id"]: task for task in bundle["tasks"]}
        by_id = {node["id"]: node for node in plan["nodes"]}
        for task in bundle["tasks"]:
            node = by_id[task["node_id"]]
            directory = Path(task["task_dir"])
            self.store.create_task(
                bundle["run_id"], node["id"], str(directory / "TASK.md"), task_dir=str(directory),
                result_file=str(directory / "result.json"), task_id=task["task_id"],
                depends_on=[tasks[parent]["task_id"] for parent in node["depends_on"]],
            )
            self.store.register_workspace(task["task_id"], "task_dir", str(directory))
            self.store.set_task_spec(task["task_id"], render_profile("report", task["task_id"]))
        return plan, bundle, tasks

    def launch(self, task, *options):
        binary = self.root / ("offline-agent-" + task["node_id"])
        binary.write_text(
            f"#!{sys.executable}\nimport runpy\nimport sys\n"
            f"sys.argv = {repr([str(FIXTURE), task['node_id'], *options])}\n"
            f"runpy.run_path({str(FIXTURE)!r}, run_name='__main__')\n",
            encoding="utf-8",
        )
        binary.chmod(0o700)
        result = self.manager.start_worker(
            task["task_id"], adapter="codex", binary=str(binary),
            protocol="outcome-v2", workspace_id=task["task_id"],
            timeout_sec=15, stall_timeout_sec=10, wait=True,
        )
        self.assertFalse(result["wait_timed_out"], result)
        self.assertTrue(result["process_exited"], result)
        return result["dispatch"]["dispatch_id"]

    def observe_and_finish(self, task, dispatch_id):
        directory = Path(task["task_dir"])
        actual = json.loads((directory / "result.json").read_text(encoding="utf-8"))
        expected = hashlib.sha256((directory / "TASK.md").read_bytes()).hexdigest()
        self.assertEqual(actual["brief_sha256"], expected)
        self.assertEqual(actual["node"], task["node_id"])
        self.store.ingest_outcome(dispatch_id)
        self.store.collect_outcome(dispatch_id)
        before = self.store.get_outcome(dispatch_id)
        self.store.review_outcome(dispatch_id, "review", before["subject_digest"],
                                  "fixture-independent-checker", "pass", notes="Recomputed TASK.md digest from disk.")
        seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
        self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="Independent fixture check passed.")
        self.assertEqual(self.store.get_task(task["task_id"])["status"], "completed")
        return seal, actual

    def exercise_template(self, template):
        plan, bundle, tasks = self.prepare(template)
        snapshot = initial_snapshot(plan)
        catalog = {"items": []}
        ordering = ancestors(plan["nodes"])
        for node in sorted(plan["nodes"], key=lambda value: (len(ordering[value["id"]]), value["id"])):
            name = node["id"]
            with self.subTest(template=template, node=name):
                advice = next_actions(plan, snapshot)
                self.assertIn(name, {action.get("node") for action in advice["actions"]})
                context = build_context(plan, name, catalog, snapshot)
                self.assertTrue(context["ready"])
                task = tasks[name]
                Path(task["task_dir"], "TASK.md").write_text(context["brief"], encoding="utf-8")
                dispatch_id = self.launch(task)
                self.assertNotEqual(self.store.get_task(task["task_id"])["status"], "completed")
                ready = {task["task_id"] for task in self.store.ready_tasks(bundle["run_id"])}
                for child in plan["nodes"]:
                    if name in child["depends_on"]:
                        self.assertNotIn(tasks[child["id"]]["task_id"], ready)
                seal, actual = self.observe_and_finish(task, dispatch_id)
                snapshot["nodes"][name] = {
                    "status": "accepted", "attempts": 1, "principal_id": "principal-" + name,
                    "settlement_ref": seal,
                }
                catalog["items"].append({
                    "id": "artifact-" + name, "kind": "artifact", "status": "verified",
                    "source": str(Path(task["task_dir"]) / "result.json"),
                    "content": json.dumps(actual), "priority": 100, "sensitivity": "internal",
                    "producer": name, "producer_digest": digest(node), "settlement_ref": seal,
                })
        self.assertEqual(next_actions(plan, snapshot)["status"], "ready_for_run_verification")
        self.assertEqual(self.store.get_run(bundle["run_id"])["status"], "active")
        self.store.complete_run(bundle["run_id"])
        self.assertEqual(self.store.get_run(bundle["run_id"])["status"], "completed")
        self.assertEqual(len(self.store.list_dispatches()), len(plan["nodes"]))

    def test_direct_template_real_worker_and_settlement(self):
        self.exercise_template("direct")

    def test_parallel_template_real_worker_and_settlement(self):
        self.exercise_template("parallel")

    def test_deliberation_template_real_worker_and_settlement(self):
        self.exercise_template("deliberation")

    def test_investigation_template_real_worker_and_settlement(self):
        self.exercise_template("investigation")

    def test_improvement_template_real_worker_and_settlement(self):
        self.exercise_template("improvement")

    def test_missing_receipt_cannot_unlock_a_downstream_task(self):
        plan, bundle, tasks = self.prepare("direct")
        dispatch_id = self.launch(tasks["execute"], "--omit-receipt")
        self.assertNotEqual(self.store.get_task(tasks["execute"]["task_id"])["status"], "completed")
        self.assertNotIn(tasks["review"]["task_id"],
                         {task["task_id"] for task in self.store.ready_tasks(bundle["run_id"])})
        with self.assertRaises((BlockedError, ConflictError)):
            self.store.finish_outcome_dispatch(dispatch_id, seal="0" * 64, notes="Must not accept a missing receipt.")
        self.assertFalse(build_context(plan, "review", {"items": []}, initial_snapshot(plan))["ready"])

    def test_independent_failed_check_prevents_settlement(self):
        plan, bundle, tasks = self.prepare("direct")
        task = tasks["execute"]
        dispatch_id = self.launch(task, "--corrupt")
        actual = json.loads(Path(task["task_dir"], "result.json").read_text(encoding="utf-8"))
        expected = hashlib.sha256(Path(task["task_dir"], "TASK.md").read_bytes()).hexdigest()
        self.assertNotEqual(actual["brief_sha256"], expected)
        self.store.ingest_outcome(dispatch_id)
        self.store.collect_outcome(dispatch_id)
        shown = self.store.get_outcome(dispatch_id)
        self.store.review_outcome(dispatch_id, "review", shown["subject_digest"],
                                  "fixture-independent-checker", "fail", notes="Result does not match the actual brief.")
        with self.assertRaises((BlockedError, ConflictError)):
            self.store.finish_outcome_dispatch(dispatch_id, seal="0" * 64, notes="Failed review must block acceptance.")
        self.assertNotIn(tasks["review"]["task_id"],
                         {task["task_id"] for task in self.store.ready_tasks(bundle["run_id"])})

    def test_generic_cannot_bypass_the_owned_write_launch_requirement(self):
        _, _, tasks = self.prepare("direct")
        task = tasks["execute"]
        with self.assertRaisesRegex(SafetyError, "unowned_launch"):
            self.manager.start_worker(
                task["task_id"], adapter="generic", protocol="outcome-v2", workspace_id=task["task_id"],
                command_template=[sys.executable, str(FIXTURE), task["node_id"]],
            )
        self.assertEqual(self.store.list_dispatches(), [])


if __name__ == "__main__":
    unittest.main()
