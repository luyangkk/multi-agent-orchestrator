"""Unit tests for MaoStore runs, tasks, DAG dependencies, dispatches, and retries."""

from __future__ import annotations

from pathlib import Path
import re
import tempfile
import unittest

from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, CycleError, NotFoundError, ValidationError
from mao.models import utc_today_str

from tests.dispatch_fixtures import claim_receipt, finish_report, new_dispatch


class TestStoreRunsAndPersistence(unittest.TestCase):
    """Run lifecycle, counts, duplicate ID rejection, and restart persistence."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-store-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.store = MaoStore(self.state_dir)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _brief(self, name: str = "TASK.md") -> str:
        path = self.tmp_dir / "tasks" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"# Brief {name}\n", encoding="utf-8")
        return str(path)

    def test_run_crud_filtering_counts_and_stop(self) -> None:
        r1 = self.store.create_run(
            name="Alpha Run",
            objective="Ship milestone 1",
            run_id="run-alpha",
            metadata={"owner": "qa"},
        )
        self.assertEqual(r1["run_id"], "run-alpha")
        self.assertEqual(r1["status"], "active")
        self.assertEqual(r1["objective"], "Ship milestone 1")
        self.assertEqual(r1["metadata"], {"owner": "qa"})

        # Duplicate explicit run_id rejected
        with self.assertRaises(ConflictError):
            self.store.create_run(name="Dup Alpha", run_id="run-alpha")

        r2 = self.store.create_run(name="Beta Run")
        self.assertTrue(r2["run_id"].startswith("run-"))

        all_runs = self.store.list_runs()
        self.assertEqual({r["run_id"] for r in all_runs}, {"run-alpha", r2["run_id"]})

        # Add tasks, gate, active worker, and messages to inspect show_run counts
        t_a = self.store.create_task("run-alpha", "task-a", self._brief("a/TASK.md"), task_id="t-a")
        t_b = self.store.create_task(
            "run-alpha", "task-b", self._brief("b/TASK.md"), depends_on=[t_a["task_id"]], task_id="t-b"
        )
        t_c = self.store.create_task("run-alpha", "task-c", self._brief("c/TASK.md"), task_id="t-c")
        self.store.create_gate(t_c["task_id"], "Approve budget?", options=["yes", "no"], category="spending")

        d_a = new_dispatch(self.store, t_a["task_id"], read=True)
        self.store.register_worker(
            d_a["dispatch_id"],
            adapter="generic",
            workdir=t_a["task_dir"],
            command=["/bin/echo", "hi"],
            log_file=str(self.tmp_dir / "a.log"),
            status="running",
        )
        self.store.send_message("run-alpha", "info", subject="Note")

        summary = self.store.show_run("run-alpha")
        self.assertEqual(summary["run_id"], "run-alpha")
        self.assertEqual(summary["task_counts"]["running"], 1)
        self.assertEqual(summary["task_counts"]["pending"], 1)
        self.assertEqual(summary["task_counts"]["blocked"], 1)
        self.assertEqual(summary["task_counts"]["ready"], 0)
        self.assertEqual(summary["open_gates"], 1)
        self.assertEqual(summary["active_workers"], 1)
        # 1 escalation from gate creation + 1 info message
        self.assertEqual(summary["unacked_messages"], 2)
        self.assertEqual(len(summary["tasks"]), 3)

        stopped = self.store.stop_run("run-alpha")
        self.assertEqual(stopped["status"], "stopped")

        active_runs = self.store.list_runs(status="active")
        self.assertEqual([r["run_id"] for r in active_runs], [r2["run_id"]])
        stopped_runs = self.store.list_runs(status="stopped")
        self.assertEqual([r["run_id"] for r in stopped_runs], ["run-alpha"])

    def test_state_persists_across_fresh_store_instances(self) -> None:
        run = self.store.create_run(name="Persist Run", run_id="run-persist")
        t1 = self.store.create_task(run["run_id"], "step-1", self._brief("s1/TASK.md"), task_id="s1")
        t2 = self.store.create_task(
            run["run_id"], "step-2", self._brief("s2/TASK.md"), depends_on=["s1"], task_id="s2"
        )
        d1 = new_dispatch(self.store, t1["task_id"])
        claim_receipt(
            self.store, d1["dispatch_id"],
            "succeeded",
            "Step 1 finished",
            files_changed=["out.txt"],
        )
        finish_report(self.store, d1)
        gate = self.store.create_gate(t2["task_id"], "Proceed?", options=["go", "stop"])

        # Simulate process restart with a brand new MaoStore pointing to same state_dir
        reloaded = MaoStore(self.state_dir)
        self.assertEqual(reloaded.get_run("run-persist")["name"], "Persist Run")
        self.assertEqual(reloaded.get_task("s1")["status"], "completed")
        self.assertEqual(reloaded.get_task("s2")["status"], "blocked")
        self.assertEqual(reloaded.get_task("s2")["open_gate_ids"], [gate["gate_id"]])
        self.assertEqual(reloaded.get_task("s2")["depends_on"], ["s1"])
        self.assertEqual(reloaded.get_dispatch(d1["dispatch_id"])["status"], "completed")
        self.assertEqual(reloaded.get_receipt(d1["dispatch_id"])["summary"], "Step 1 finished")
        inbox = reloaded.check_inbox(run_id="run-persist")
        self.assertEqual([m["kind"] for m in inbox["messages"]], ["worker_done", "escalation"])


class TestTaskDAG(unittest.TestCase):
    """Task initial readiness, DAG propagation, cycle rejection, and topological ordering."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-dag-")
        self.tmp_dir = Path(self._tmp.name)
        self.store = MaoStore(self.tmp_dir / "state")
        self.run = self.store.create_run(name="DAG Run", run_id="run-dag")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _brief(self, slug: str) -> str:
        path = self.tmp_dir / "tasks" / slug / "TASK.md"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"# {slug}\n", encoding="utf-8")
        return str(path)

    def _complete_task(self, task_id: str, summary: str = "Done") -> dict:
        disp = new_dispatch(self.store, task_id)
        claim_receipt(self.store, disp["dispatch_id"], "succeeded", summary)
        return finish_report(self.store, disp)

    def _reject_for_retry(self, dispatch):
        dispatch_id = dispatch["dispatch_id"]
        self.store.reject_dispatch(dispatch_id, reason="Fixture rejection")
        self.store.release_workspace(dispatch["workspace_id"], dispatch_id, dispatch["generation"])

    def test_initial_task_readiness_states(self) -> None:
        t_no_deps = self.store.create_task(self.run["run_id"], "a", self._brief("a"), task_id="A")
        self.assertEqual(t_no_deps["status"], "ready")

        t_unmet = self.store.create_task(
            self.run["run_id"], "b", self._brief("b"), depends_on=["A"], task_id="B"
        )
        self.assertEqual(t_unmet["status"], "pending")

        # Complete A first, then create C depending on already-completed A
        self._complete_task("A")
        t_met = self.store.create_task(
            self.run["run_id"], "c", self._brief("c"), depends_on=["A"], task_id="C"
        )
        self.assertEqual(t_met["status"], "ready")

        # Duplicate task_id and duplicate slug in same run rejected
        with self.assertRaises(ConflictError):
            self.store.create_task(self.run["run_id"], "dup-id", self._brief("dup"), task_id="A")
        with self.assertRaises(ConflictError):
            self.store.create_task(self.run["run_id"], "a", self._brief("dup2"), task_id="A-dup")

    def test_add_dependency_demotes_ready_task_when_unmet(self) -> None:
        self.store.create_task(self.run["run_id"], "a", self._brief("a"), task_id="A")
        b = self.store.create_task(self.run["run_id"], "b", self._brief("b"), task_id="B")
        self.assertEqual(b["status"], "ready")

        b_after = self.store.add_dependency("B", "A")
        self.assertEqual(b_after["status"], "pending")
        self.assertEqual(b_after["depends_on"], ["A"])

    def test_linear_and_diamond_dag_readiness_propagation(self) -> None:
        # Diamond: A -> B, A -> C, B + C -> D
        self.store.create_task(self.run["run_id"], "a", self._brief("a"), task_id="A")
        self.store.create_task(
            self.run["run_id"], "b", self._brief("b"), depends_on=["A"], task_id="B"
        )
        self.store.create_task(
            self.run["run_id"], "c", self._brief("c"), depends_on=["A"], task_id="C"
        )
        self.store.create_task(
            self.run["run_id"], "d", self._brief("d"), depends_on=["B", "C"], task_id="D"
        )

        self.assertEqual([t["task_id"] for t in self.store.ready_tasks(self.run["run_id"])], ["A"])

        # Complete A -> promotes B and C, NOT D
        res_a = self._complete_task("A")
        self.assertEqual(set(res_a["unblocked_tasks"]), {"B", "C"})
        self.assertEqual(self.store.get_task("B")["status"], "ready")
        self.assertEqual(self.store.get_task("C")["status"], "ready")
        self.assertEqual(self.store.get_task("D")["status"], "pending")

        # Complete B alone -> D MUST remain pending
        res_b = self._complete_task("B")
        self.assertEqual(res_b["unblocked_tasks"], [])
        self.assertEqual(self.store.get_task("D")["status"], "pending")

        # Complete C -> now BOTH B and C succeeded, D becomes ready
        res_c = self._complete_task("C")
        self.assertEqual(res_c["unblocked_tasks"], ["D"])
        self.assertEqual(self.store.get_task("D")["status"], "ready")

        dag = self.store.get_dag(self.run["run_id"])
        topo = dag["topological_order"]
        self.assertEqual(set(topo), {"A", "B", "C", "D"})
        for edge in dag["edges"]:
            self.assertLess(topo.index(edge["from"]), topo.index(edge["to"]))

    def test_failed_upstream_does_not_promote_downstream(self) -> None:
        self.store.create_task(self.run["run_id"], "up", self._brief("up"), task_id="UP")
        self.store.create_task(
            self.run["run_id"], "down", self._brief("down"), depends_on=["UP"], task_id="DOWN"
        )

        d1 = new_dispatch(self.store, "UP")
        res_fail = claim_receipt(self.store, d1["dispatch_id"], "failed", "Upstream crashed")
        self.assertEqual(res_fail["unblocked_tasks"], [])
        self._reject_for_retry(d1)
        self.assertEqual(self.store.get_task("UP")["status"], "failed")
        self.assertEqual(self.store.get_task("DOWN")["status"], "pending")

        # Retrying UP and succeeding promotes DOWN
        d2 = self.store.create_dispatch("UP", retry_of=d1["dispatch_id"], change_summary="Fixed bug")
        res_ok = finish_report(self.store, d2)
        self.assertEqual(res_ok["unblocked_tasks"], ["DOWN"])
        self.assertEqual(self.store.get_task("DOWN")["status"], "ready")

    def test_cycle_and_dependency_validation_errors(self) -> None:
        # Self-dependency on create
        with self.assertRaises(CycleError):
            self.store.create_task(
                self.run["run_id"],
                "self",
                self._brief("self"),
                depends_on=["SELF"],
                task_id="SELF",
            )

        self.store.create_task(self.run["run_id"], "a", self._brief("a"), task_id="A")
        self.store.create_task(
            self.run["run_id"], "b", self._brief("b"), depends_on=["A"], task_id="B"
        )
        self.store.create_task(
            self.run["run_id"], "c", self._brief("c"), depends_on=["B"], task_id="C"
        )

        # Self-dependency on add_dependency
        with self.assertRaises(CycleError):
            self.store.add_dependency("A", "A")

        # 2-node cycle: B depends on A, adding A depends on B creates A -> B -> A
        with self.assertRaises(CycleError):
            self.store.add_dependency("A", "B")

        # 3-node transitive cycle: C -> B -> A, adding A depends on C closes A -> C -> B -> A
        with self.assertRaises(CycleError):
            self.store.add_dependency("A", "C")

        # Missing dependency on create_task and add_dependency
        with self.assertRaises(NotFoundError):
            self.store.create_task(
                self.run["run_id"],
                "missing-dep",
                self._brief("md"),
                depends_on=["NO_SUCH_TASK"],
                task_id="MD",
            )
        with self.assertRaises(NotFoundError):
            self.store.add_dependency("A", "NO_SUCH_TASK")

        # Cross-run dependency rejected on create_task and add_dependency
        other_run = self.store.create_run(name="Other Run", run_id="run-other")
        self.store.create_task(other_run["run_id"], "x", self._brief("x"), task_id="X")
        with self.assertRaises(ValidationError):
            self.store.create_task(
                other_run["run_id"],
                "y",
                self._brief("y"),
                depends_on=["A"],
                task_id="Y",
            )
        with self.assertRaises(ValidationError):
            self.store.add_dependency("X", "A")

        # DAG remains valid and acyclic after all rejected mutations
        dag = self.store.get_dag(self.run["run_id"])
        self.assertEqual(dag["topological_order"], ["A", "B", "C"])


class TestDispatchAndRetrySemantics(unittest.TestCase):
    """Deterministic dispatch IDs, retry chains, task_dir reuse, and stale receipt rejection."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-dispatch-")
        self.tmp_dir = Path(self._tmp.name)
        self.store = MaoStore(self.tmp_dir / "state")
        self.run = self.store.create_run(name="Dispatch Run", run_id="run-disp")
        self.task_dir = self.tmp_dir / "tasks" / "report"
        self.task_dir.mkdir(parents=True, exist_ok=True)
        self.brief_path = self.task_dir / "TASK.md"
        self.brief_path.write_text("# Report Brief\n", encoding="utf-8")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _reject_for_retry(self, dispatch):
        dispatch_id = dispatch["dispatch_id"]
        self.store.reject_dispatch(dispatch_id, reason="Fixture rejection")
        self.store.release_workspace(dispatch["workspace_id"], dispatch_id, dispatch["generation"])

    def test_deterministic_ids_retry_chain_and_task_dir_reuse(self) -> None:
        task = self.store.create_task(
            self.run["run_id"],
            "report",
            str(self.brief_path),
            task_dir=str(self.task_dir),
            task_id="t-report",
        )
        today = utc_today_str()

        d1 = new_dispatch(self.store, task["task_id"])
        self.assertRegex(d1["dispatch_id"], rf"^{re.escape(today)}-report-01-[0-9a-f]{{8}}$")
        self.assertRegex(d1["launch_token"], r"^[0-9a-f]{32}$")
        self.assertEqual(d1["attempt"], 1)
        self.assertIsNone(d1["retry_of"])
        self.assertEqual(d1["retry_chain"], [d1["dispatch_id"]])
        self.assertEqual(d1["task_dir"], str(self.task_dir))

        # Fail attempt 1
        self._reject_for_retry(d1)

        # Attempt 2 with explicit retry_of and change_summary
        d2 = self.store.create_dispatch(
            task["task_id"],
            retry_of=d1["dispatch_id"],
            change_summary="Split section 3 into smaller chunks",
        )
        self.assertRegex(d2["dispatch_id"], rf"^{re.escape(today)}-report-02-[0-9a-f]{{8}}$")
        self.assertRegex(d2["launch_token"], r"^[0-9a-f]{32}$")
        self.assertNotEqual(d2["launch_token"], d1["launch_token"])
        self.assertEqual(d2["attempt"], 2)
        self.assertEqual(d2["retry_of"], d1["dispatch_id"])
        self.assertEqual(d2["change_summary"], "Split section 3 into smaller chunks")
        self.assertEqual(d2["task_dir"], d1["task_dir"])
        self.assertEqual(d2["retry_chain"], [d1["dispatch_id"], d2["dispatch_id"]])

        # Fail attempt 2
        self._reject_for_retry(d2)

        # Attempt 3 without explicit retry_of auto-links to attempt 2
        d3 = self.store.create_dispatch(
            task["task_id"],
            change_summary="Added fallback source",
        )
        self.assertRegex(d3["dispatch_id"], rf"^{re.escape(today)}-report-03-[0-9a-f]{{8}}$")
        self.assertRegex(d3["launch_token"], r"^[0-9a-f]{32}$")
        self.assertNotEqual(d3["launch_token"], d2["launch_token"])
        self.assertEqual(d3["attempt"], 3)
        self.assertEqual(d3["retry_of"], d2["dispatch_id"])
        self.assertEqual(d3["task_dir"], str(self.task_dir))
        self.assertEqual(
            d3["retry_chain"],
            [d1["dispatch_id"], d2["dispatch_id"], d3["dispatch_id"]],
        )

        # Invalid retry_of (nonexistent or belonging to another task) rejected
        other_brief = self.tmp_dir / "tasks" / "other" / "TASK.md"
        other_brief.parent.mkdir(parents=True, exist_ok=True)
        other_brief.write_text("# Other\n", encoding="utf-8")
        other = self.store.create_task(
            self.run["run_id"], "other", str(other_brief), task_id="t-other"
        )
        with self.assertRaises(ValidationError):
            new_dispatch(self.store, other["task_id"], retry_of=d1["dispatch_id"])

    def test_three_operational_failures_require_reopen_before_retry(self) -> None:
        task = self.store.create_task(self.run["run_id"], "breaker", str(self.brief_path))
        task_id = task["task_id"]
        dispatch = new_dispatch(self.store, task_id, read=True)
        for failures in range(1, 4):
            dispatch_id = dispatch["dispatch_id"]
            self.store.register_worker(
                dispatch_id, adapter="generic", workdir=dispatch["task_dir"], command=["fixture"],
                log_file=str(self.tmp_dir / f"attempt-{failures}.log"), status="running",
            )
            claim_receipt(self.store, dispatch_id, "failed", "Worker claim")
            ended = self.store.settle_worker_and_dispatch(
                dispatch_id, "timed_out", termination_reason="timeout",
                exit_confirmed_at="2026-12-18T01:00:00Z",
            )
            self.assertEqual(ended["dispatch"]["failure_count"], failures)
            self._reject_for_retry(dispatch)
            if failures < 3:
                dispatch = self.store.create_dispatch(task_id, retry_of=dispatch_id)
        self.assertEqual(self.store.get_dispatch(dispatch_id)["status"], "circuit_broken")
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(task_id, retry_of=dispatch_id)
        self.store.reopen_task(task_id, notes="Fixed the runtime issue")
        self.assertEqual(self.store.create_dispatch(task_id)["failure_count"], 0)

    def test_dispatch_guards_and_stale_receipt_rejection(self) -> None:
        t_up = self.store.create_task(
            self.run["run_id"], "up", str(self.brief_path), task_id="t-up"
        )
        t_down = self.store.create_task(
            self.run["run_id"],
            "down",
            str(self.brief_path),
            depends_on=[t_up["task_id"]],
            task_id="t-down",
        )

        # Pending task (unmet deps) cannot be dispatched
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(t_down["task_id"])

        # Create dispatch 1, then supersede with dispatch 2 -> stale d1 cannot settle task
        d1 = new_dispatch(self.store, t_up["task_id"])
        self._reject_for_retry(d1)
        d2 = self.store.create_dispatch(t_up["task_id"], retry_of=d1["dispatch_id"])
        with self.assertRaises(ConflictError):
            claim_receipt(self.store, d1["dispatch_id"], "succeeded", "Late stale receipt")

        # Settle d2 -> task is now completed -> further dispatch rejected with ConflictError
        finish_report(self.store, d2)
        self.assertEqual(self.store.get_task(t_up["task_id"])["status"], "completed")
        with self.assertRaises(ConflictError):
            self.store.create_dispatch(t_up["task_id"])


if __name__ == "__main__":
    unittest.main()
