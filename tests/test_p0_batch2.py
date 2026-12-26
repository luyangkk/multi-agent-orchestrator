"""Regression tests for mao P0 fixes Batch 2 (P0-06, P0-08)."""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError
from mao.models import SCHEMA_VERSION
from mao.worker import WorkerManager
from tests.dispatch_fixtures import claim_receipt, finish_report, freeze_report


REPO_ROOT = Path(__file__).resolve().parent.parent


def _clean_env(state_dir: Path | None = None, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("MAO_")}
    existing_pp = env.get("PYTHONPATH", "")
    parts = [p for p in existing_pp.split(os.pathsep) if p] if existing_pp else []
    if str(REPO_ROOT) not in parts:
        parts.insert(0, str(REPO_ROOT))
    env["PYTHONPATH"] = os.pathsep.join(parts)
    if state_dir is not None:
        env["MAO_STATE_DIR"] = str(state_dir)
    if extra:
        env.update(extra)
    return env


def _run_mao_cli(
    state_dir: Path,
    *args: str,
    extra_env: dict[str, str] | None = None,
) -> tuple[int, str, str]:
    proc = subprocess.run(
        [sys.executable, "-m", "mao", "--state-dir", str(state_dir), "--json", *args],
        cwd=str(REPO_ROOT),
        env=_clean_env(extra=extra_env),
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


class TestP006LaunchBindingAndReceiptAuthenticity(unittest.TestCase):
    """P0-06: Globally unique launch binding, launch_token validation, and pre-existing receipt refusal."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-p006-")
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _attempt(self, state, name, *, dispatch_id=None):
        store = MaoStore(state)
        run = store.create_run(name)
        directory = self.tmp_dir / "shared-workspace"
        directory.mkdir(exist_ok=True)
        brief = directory / "TASK.md"
        brief.write_text("Fixture brief", encoding="utf-8")
        task = store.create_task(run["run_id"], "report", str(brief))
        freeze_report(store, task["task_id"], read=True)
        return store, store.create_dispatch(task["task_id"], dispatch_id=dispatch_id)

    def test_fresh_state_cannot_adopt_another_dispatch_receipt(self):
        state_a, state_b = self.tmp_dir / "a", self.tmp_dir / "b"
        a, first = self._attempt(state_a, "first", dispatch_id="fixed-attempt")
        b, second = self._attempt(state_b, "second", dispatch_id="fixed-attempt")
        key = first["dispatch_id"]
        self.assertNotEqual(first["launch_token"], second["launch_token"])
        exported = self.tmp_dir / "export.json"
        rc, _, err = _run_mao_cli(
            state_a, "receipt", "record", "--dispatch", key, "--outcome", "succeeded",
            "--summary", "First run", "--launch-token", first["launch_token"], "--write-file", str(exported),
        )
        self.assertEqual(rc, 0, err)
        self.assertTrue(a.has_receipt(key))
        rc, _, err = _run_mao_cli(state_b, "receipt", "ingest", "--dispatch", key, "--file", str(exported))
        self.assertEqual(rc, 2, err)
        self.assertFalse(b.has_receipt(key))
        self.assertEqual(b.get_task(second["task_id"])["status"], "dispatched")

    def test_existing_receipt_path_refuses_worker_start(self):
        store, dispatch = self._attempt(self.tmp_dir / "state", "first", dispatch_id="fixed-attempt")
        path = Path(dispatch["task_dir"]) / "fixed-attempt.receipt.json"
        path.write_text("previous receipt", encoding="utf-8")
        with self.assertRaises(ConflictError):
            WorkerManager(store).start_worker(dispatch["task_id"], dispatch_id="fixed-attempt",
                                              adapter="generic", command_template=["/bin/true"])
        self.assertFalse(store.has_receipt("fixed-attempt"))
        self.assertIsNone(store.get_dispatch("fixed-attempt")["worker"])

    def test_supervisor_rejects_receipt_from_wrong_launch(self):
        state = self.tmp_dir / "state"
        store, dispatch = self._attempt(state, "validate")
        writer = """
import json, os
from pathlib import Path
Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps({
    "dispatch_id": os.environ["MAO_DISPATCH_ID"],
    "launch_token": "f" * 32,
    "outcome": "succeeded",
    "summary": "Wrong launch",
    "files_changed": [],
    "remaining_work": "",
}))
"""
        attempt = WorkerManager(store).start_worker(
            dispatch["task_id"], dispatch_id=dispatch["dispatch_id"], adapter="generic",
            command_template=[sys.executable, "-c", writer], timeout_sec=10, wait=True,
        )
        self.assertEqual(attempt["dispatch"]["status"], "unverified")
        self.assertFalse(store.has_receipt(dispatch["dispatch_id"]))
        self.assertIn("Receipt launch_token mismatch", [
            message["subject"] for message in store.list_messages(kinds=["escalation"])
        ])


class TestP008DagProvenanceAndInvalidation(unittest.TestCase):
    """P0-08: Upstream dispatch provenance snapshots, stale receipt rejection, and reopen/dep/gate guards."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-p008-")
        self.tmp_dir = Path(self._tmp.name)
        self.state_dir = self.tmp_dir / "state"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _mk_task(
        self, run_id: str, slug: str, deps: list[str] | None = None, *, task_id: str | None = None
    ) -> tuple[dict, Path]:
        td = self.tmp_dir / "tasks" / slug
        td.mkdir(parents=True, exist_ok=True)
        bp = td / "TASK.md"
        bp.write_text(f"# {slug}\n", encoding="utf-8")
        task = self.store.create_task(
            run_id,
            slug,
            str(bp),
            task_dir=str(td),
            depends_on=deps,
            task_id=task_id,
        )
        freeze_report(self.store, task["task_id"])
        return task, td

    def test_reopen_requires_downstream_attempt_to_settle(self):
        run = self.store.create_run("provenance")
        parent, _ = self._mk_task(run["run_id"], "up")
        child, _ = self._mk_task(run["run_id"], "down", [parent["task_id"]])
        upstream = self.store.create_dispatch(parent["task_id"])
        finish_report(self.store, upstream)
        downstream = self.store.create_dispatch(child["task_id"])
        self.assertEqual(downstream["upstream_dispatches"], {parent["task_id"]: upstream["dispatch_id"]})
        with self.assertRaises(ConflictError):
            self.store.reopen_task(parent["task_id"], notes="Needs recheck")

        key = downstream["dispatch_id"]
        self.store.reject_dispatch(key, reason="Recheck upstream")
        self.store.release_workspace(downstream["workspace_id"], key, downstream["generation"])
        self.store.reopen_task(parent["task_id"], notes="Needs recheck", cascade=True)
        with self.assertRaises(ConflictError):
            claim_receipt(self.store, key)
        self.assertEqual(self.store.get_task(child["task_id"])["status"], "pending")

    def test_new_dependency_cannot_rebind_a_prepared_attempt(self):
        run = self.store.create_run("dependency")
        parent, _ = self._mk_task(run["run_id"], "up")
        child, _ = self._mk_task(run["run_id"], "down")
        dispatch = self.store.create_dispatch(child["task_id"])
        gate = self.store.create_gate(child["task_id"], "Proceed?")
        with self.assertRaises(ConflictError):
            self.store.add_dependency(child["task_id"], parent["task_id"])

        # Exercise the start-time check against an old or interrupted coordinator's writes.
        with self.store._connect(write=True) as conn:
            conn.execute("INSERT INTO task_dependencies VALUES (?, ?)", (child["task_id"], parent["task_id"]))
        resolved = self.store.resolve_gate(gate["gate_id"], "yes")
        self.assertEqual(resolved["task_status"], "pending")
        with self.assertRaisesRegex(BlockedError, "upstream dependencies"):
            self.store.register_worker(
                dispatch["dispatch_id"], adapter="claude", workdir=dispatch["task_dir"],
                command=["fixture"], log_file=str(self.tmp_dir / "worker.log"),
            )
        self.assertEqual(claim_receipt(self.store, dispatch["dispatch_id"])["unblocked_tasks"], [])
        self.assertEqual(self.store.get_task(child["task_id"])["status"], "pending")

if __name__ == "__main__":
    unittest.main()
