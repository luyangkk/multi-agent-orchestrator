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


class TestBatch2SchemaMigrations(unittest.TestCase):
    """Schema v4 -> v5 and legacy v2 -> v5 upgrades preserve data without loss."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-mig-v5-")
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_v4_to_v5_migration_preserves_data_and_enforces_unmet_deps_on_legacy_dispatches(
        self,
    ) -> None:
        v4_dir = self.tmp_dir / "v4_state"
        v4_dir.mkdir(parents=True, exist_ok=True)
        db_path = v4_dir / "state.db"
        now = "2026-12-10T12:00:00Z"

        # Construct an authentic schema v4 store (16-column dispatches without launch_token / upstream_dispatches_json)
        conn = sqlite3.connect(str(db_path))
        conn.executescript(
            """
            CREATE TABLE runs (
                run_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                objective TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL CHECK(status IN ('active','stopped','completed')),
                metadata_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE tasks (
                task_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                slug TEXT NOT NULL,
                title TEXT NOT NULL,
                brief_path TEXT NOT NULL,
                task_dir TEXT NOT NULL,
                result_file TEXT,
                status TEXT NOT NULL CHECK(status IN ('pending','ready','dispatched','running','completed','failed','blocked')),
                pre_block_status TEXT,
                current_dispatch_id TEXT,
                verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')),
                verification_notes TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(run_id, slug)
            );
            CREATE TABLE task_dependencies (
                task_id TEXT NOT NULL REFERENCES tasks(task_id),
                depends_on_task_id TEXT NOT NULL REFERENCES tasks(task_id),
                PRIMARY KEY (task_id, depends_on_task_id)
            );
            CREATE TABLE dispatches (
                dispatch_id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL REFERENCES tasks(task_id),
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                attempt INTEGER NOT NULL CHECK(attempt >= 1),
                retry_of TEXT REFERENCES dispatches(dispatch_id),
                change_summary TEXT NOT NULL DEFAULT '',
                task_dir TEXT NOT NULL,
                brief_path TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('created','running','completed','failed','stopped','stalled','unverified','circuit_broken')),
                failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count >= 0),
                last_failure TEXT,
                progress_note TEXT,
                progress_updated_at TEXT,
                created_at TEXT NOT NULL,
                started_at TEXT,
                ended_at TEXT
            );
            CREATE TABLE workers (
                worker_id TEXT PRIMARY KEY,
                dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
                task_id TEXT NOT NULL REFERENCES tasks(task_id),
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                adapter TEXT NOT NULL CHECK(adapter IN ('claude','agy','generic')),
                host TEXT NOT NULL DEFAULT 'local',
                workdir TEXT NOT NULL,
                model TEXT,
                effort TEXT,
                permission_mode TEXT,
                allowed_tools_json TEXT NOT NULL DEFAULT '[]',
                disallowed_tools_json TEXT NOT NULL DEFAULT '[]',
                skip_permissions INTEGER NOT NULL DEFAULT 0,
                timeout_sec INTEGER NOT NULL CHECK(timeout_sec > 0),
                stall_timeout_sec INTEGER NOT NULL CHECK(stall_timeout_sec > 0),
                command_json TEXT NOT NULL,
                prompt_prefix TEXT,
                pid INTEGER,
                pgid INTEGER,
                supervisor_pid INTEGER,
                log_file TEXT NOT NULL,
                result_file TEXT,
                status TEXT NOT NULL CHECK(status IN ('starting','running','exited','stopped','timed_out','stalled','released','abandoned')),
                exit_code INTEGER,
                termination_reason TEXT,
                stalled_alerted INTEGER NOT NULL DEFAULT 0,
                last_heartbeat_at TEXT,
                last_log_size INTEGER NOT NULL DEFAULT 0,
                last_result_size INTEGER NOT NULL DEFAULT 0,
                started_at TEXT,
                ended_at TEXT,
                released_at TEXT,
                created_at TEXT
            );
            CREATE TABLE messages (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT NOT NULL UNIQUE,
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                task_id TEXT REFERENCES tasks(task_id),
                dispatch_id TEXT REFERENCES dispatches(dispatch_id),
                recipient TEXT NOT NULL,
                sender TEXT NOT NULL,
                kind TEXT NOT NULL CHECK(kind IN ('worker_done','escalation','question','heartbeat','info')),
                subject TEXT NOT NULL DEFAULT '',
                body TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                thread_id TEXT,
                reply_to TEXT,
                created_at TEXT NOT NULL,
                acked_at TEXT,
                acked_by TEXT
            );
            CREATE TABLE gates (
                gate_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                task_id TEXT NOT NULL REFERENCES tasks(task_id),
                category TEXT NOT NULL CHECK(category IN ('spending','sending','deleting','permissions','direction','other')),
                question TEXT NOT NULL,
                options_json TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL CHECK(status IN ('open','resolved')),
                resolution TEXT,
                resolved_by TEXT,
                resolution_notes TEXT,
                created_at TEXT NOT NULL,
                resolved_at TEXT
            );
            CREATE TABLE receipts (
                receipt_id TEXT PRIMARY KEY,
                dispatch_id TEXT NOT NULL UNIQUE REFERENCES dispatches(dispatch_id),
                task_id TEXT NOT NULL REFERENCES tasks(task_id),
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                outcome TEXT NOT NULL CHECK(outcome IN ('succeeded','failed')),
                summary TEXT NOT NULL,
                files_changed_json TEXT NOT NULL DEFAULT '[]',
                remaining_work TEXT NOT NULL DEFAULT '',
                verification_status TEXT NOT NULL DEFAULT 'unverified' CHECK(verification_status IN ('unverified','verified','internal-only')),
                verification_notes TEXT,
                created_at TEXT NOT NULL,
                verified_at TEXT
            );
            CREATE TABLE questions (
                question_id TEXT PRIMARY KEY,
                message_id TEXT NOT NULL UNIQUE REFERENCES messages(message_id),
                run_id TEXT NOT NULL REFERENCES runs(run_id),
                task_id TEXT REFERENCES tasks(task_id),
                dispatch_id TEXT REFERENCES dispatches(dispatch_id),
                asker TEXT NOT NULL,
                recipient TEXT NOT NULL,
                question TEXT NOT NULL,
                options_json TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','answered','closed')),
                answer_message_id TEXT REFERENCES messages(message_id),
                answer_body TEXT,
                answered_by TEXT,
                created_at TEXT NOT NULL,
                answered_at TEXT,
                closed_at TEXT
            );
            CREATE TABLE mutation_receipts (
                request_id TEXT PRIMARY KEY,
                method TEXT NOT NULL,
                payload_hash TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('pending','completed')),
                response_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE UNIQUE INDEX idx_workers_one_active_per_task ON workers(task_id) WHERE status IN ('starting', 'running', 'stalled');
            """
        )
        conn.execute(
            "INSERT INTO runs VALUES ('run-v4', 'V4 Run', 'upgrade test', 'active', '{}', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-up', 'run-v4', 'up', 'up', '/tmp/up/TASK.md', '/tmp/up', "
            "NULL, 'completed', NULL, 'd-up-1', 'verified', 'ok', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-ok-down', 'run-v4', 'ok-down', 'ok-down', '/tmp/ok/TASK.md', '/tmp/ok', "
            "NULL, 'failed', NULL, 'd-ok-1', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-unmet-up', 'run-v4', 'unmet-up', 'unmet-up', '/tmp/uu/TASK.md', '/tmp/uu', "
            "NULL, 'ready', NULL, NULL, 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO tasks VALUES ('t-bad-down', 'run-v4', 'bad-down', 'bad-down', '/tmp/bd/TASK.md', '/tmp/bd', "
            "NULL, 'failed', NULL, 'd-bad-1', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute("INSERT INTO task_dependencies VALUES ('t-ok-down', 't-up')")
        conn.execute("INSERT INTO task_dependencies VALUES ('t-bad-down', 't-unmet-up')")
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-up-1', 't-up', 'run-v4', 1, NULL, '', '/tmp/up', "
            "'/tmp/up/TASK.md', 'completed', 0, NULL, NULL, NULL, ?, ?, ?)",
            (now, now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-ok-1', 't-ok-down', 'run-v4', 1, NULL, '', '/tmp/ok', "
            "'/tmp/ok/TASK.md', 'unverified', 1, 'awaiting receipt', NULL, NULL, ?, ?, ?)",
            (now, now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-bad-1', 't-bad-down', 'run-v4', 1, NULL, '', '/tmp/bd', "
            "'/tmp/bd/TASK.md', 'unverified', 1, 'awaiting receipt', NULL, NULL, ?, ?, ?)",
            (now, now, now),
        )
        conn.execute("PRAGMA user_version = 4")
        conn.commit()
        conn.close()

        # Open with MaoStore -> upgrades v4 -> v5 cleanly with zero data loss
        store = MaoStore(v4_dir)
        chk = sqlite3.connect(str(db_path))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        cols = {r[1] for r in chk.execute("PRAGMA table_info(dispatches)").fetchall()}
        self.assertIn("launch_token", cols)
        self.assertIn("upstream_dispatches_json", cols)
        chk.close()

        # Legacy migrated rows preserve None for new fields
        leg_ok = store.get_dispatch("d-ok-1")
        self.assertIsNone(leg_ok["launch_token"])
        self.assertIsNone(leg_ok["upstream_dispatches"])

        for dispatch_id in ("d-ok-1", "d-bad-1"):
            with self.assertRaisesRegex(ConflictError, "--state-dir"):
                store.record_receipt(dispatch_id, "succeeded", "Late historical receipt")
            self.assertFalse(store.has_receipt(dispatch_id))
        self.assertEqual(store.get_task("t-ok-down")["status"], "failed")
        with self.assertRaisesRegex(ConflictError, "--state-dir"):
            store.create_dispatch("t-ok-down")

    def test_legacy_v2_with_duplicate_active_workers_recovers_to_v5(self) -> None:
        """P0-12 compatibility: legacy v2 DB with duplicate starting rows recovers and upgrades cleanly to v5."""
        from tests.test_p0_batch1 import _create_legacy_v2_db

        v2_dir = self.tmp_dir / "v2_dup_state"
        v2_dir.mkdir(parents=True, exist_ok=True)
        db_path = v2_dir / "state.db"
        now = "2026-01-20T10:00:00Z"

        conn = _create_legacy_v2_db(db_path)
        conn.execute("INSERT INTO runs VALUES ('run-v2', 'Legacy', '', 'active', '{}', ?, ?)", (now, now))
        conn.execute(
            "INSERT INTO tasks VALUES ('t-1', 'run-v2', 'slug1', 'slug1', '/tmp/TASK.md', '/tmp', "
            "NULL, 'dispatched', NULL, 'd-2', 'unverified', NULL, ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-1', 't-1', 'run-v2', 1, NULL, '', '/tmp', '/tmp/TASK.md', "
            "'created', 0, NULL, NULL, NULL, ?, NULL, NULL)",
            (now,),
        )
        conn.execute(
            "INSERT INTO dispatches VALUES ('d-2', 't-1', 'run-v2', 2, 'd-1', '', '/tmp', '/tmp/TASK.md', "
            "'created', 0, NULL, NULL, NULL, ?, NULL, NULL)",
            (now,),
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-d-1', 'd-1', 't-1', 'run-v2', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/1.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        conn.execute(
            "INSERT INTO workers VALUES ('wrk-d-2', 'd-2', 't-1', 'run-v2', 'generic', 'local', '/tmp', "
            "NULL, NULL, NULL, '[]', '[]', 0, 60, 30, '[\"true\"]', NULL, NULL, NULL, NULL, "
            "'/tmp/2.log', NULL, 'starting', NULL, NULL, 0, NULL, 0, 0, NULL, NULL, NULL)"
        )
        conn.commit()
        conn.close()

        # Normal open fails with actionable ConflictError mentioning v5 target
        with self.assertRaises(ConflictError) as ctx_v2:
            MaoStore(v2_dir)
        self.assertEqual(ctx_v2.exception.details.get("target_schema_version"), SCHEMA_VERSION)

        # recover_upgrade completes upgrade to v5 cleanly
        rec = MaoStore.recover_upgrade(v2_dir)
        self.assertTrue(rec["upgraded"])
        self.assertEqual(rec["schema_version"], SCHEMA_VERSION)

        store = MaoStore(v2_dir)
        chk = sqlite3.connect(str(db_path))
        self.assertEqual(chk.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
        self.assertEqual(chk.execute("PRAGMA foreign_key_check").fetchall(), [])
        cols = {r[1] for r in chk.execute("PRAGMA table_info(dispatches)").fetchall()}
        self.assertIn("launch_token", cols)
        self.assertIn("upstream_dispatches_json", cols)
        chk.close()
        self.assertEqual(store.get_dispatch("d-1")["status"], "failed")
        self.assertEqual(store.get_dispatch("d-2")["status"], "created")


if __name__ == "__main__":
    unittest.main()
