"""Batch 1 routing primitives, operating only on disposable local state."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import tempfile
import threading
import unittest
from unittest import mock

from mao._supervisor import settle_exited_worker
from mao.cli import main
from mao.db import MaoStore, _SCHEMA_STATEMENTS
from mao.errors import BlockedError, ConflictError, MaoError, SafetyError
from mao.failures import classify_failure
from mao.models import FAILURE_CLASSES, SCHEMA_VERSION
from mao.preflight import preflight
from tests.dispatch_fixtures import archived_dispatch, archived_receipt, archived_worker, claim_receipt, new_dispatch


class RoutingTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = self.root / "state"

    def rebuild_draft_table(self, store, table, omitted_column):
        """Create a draft schema fixture on SQLite versions without ALTER TABLE DROP COLUMN."""
        create_prefix = f"CREATE TABLE IF NOT EXISTS {table} ("
        ddl = next(sql for sql in _SCHEMA_STATEMENTS if sql.strip().startswith(create_prefix))
        ddl = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith(f"{omitted_column} "))
        ddl = re.sub(r",(\s*\))\s*$", r"\1", ddl)
        with closing(store._open_connection(foreign_keys=False)) as conn, conn:
            conn.execute("BEGIN")
            indexes = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = ? AND sql IS NOT NULL",
                (table,),
            ).fetchall()
            store._rebuild_table_preserving_columns(conn, table, ddl)
            for index in indexes:
                conn.execute(index["sql"])

    def cli(self, *args, code=0):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            rc = main(["--state-dir", str(self.state), *args, "--json"])
        self.assertEqual(rc, code, stderr.getvalue() + stdout.getvalue())
        if code:
            self.assertEqual(stdout.getvalue(), "")
            return json.loads(stderr.getvalue())["error"]
        self.assertEqual(stderr.getvalue(), "")
        return json.loads(stdout.getvalue())


class PreflightTest(RoutingTest):
    def test_fake_binaries_probe_config_metadata_and_suppress_raw_output(self):
        config = self.root / ".codex"
        config.mkdir()
        (config / "auth.json").write_text("PRIVATE_FILE", encoding="utf-8")
        for name, version, help_text in [
            ("claude", "2.3.4 (Claude Code)", "--print --permission-mode dontAsk"),
            ("agy", "agy version 1.2.3", "-p --mode accept-edits"),  # no sandbox
            ("codex", "codex-cli 0.91.0", "exec --sandbox read-only"),
        ]:
            binary = self.root / name
            binary.write_text(
                "#!/bin/sh\n"
                'test -z "$SECRET" && test ! -e "$HOME/.codex/auth.json" || exit 1\n'
                'case "$1" in\n'
                f'--version) echo "{version} PRIVATE_VERSION" ;;\n'
                f'--help) echo "{help_text} PRIVATE_HELP" >&2 ;;\n'
                'exec) test "$2" = --help && echo "--sandbox read-only workspace-write -C --json -o '
                '--skip-git-repo-check --ignore-user-config --ignore-rules --disable -c -m PRIVATE_HELP" ;;\n'
                '*) exit 1 ;;\nesac\n',
                encoding="utf-8",
            )
            binary.chmod(0o700)

        with mock.patch.dict(os.environ, {
            "PATH": str(self.root), "HOME": str(self.root), "SECRET": "PRIVATE_ENV",
        }, clear=True):
            result = self.cli("preflight")
            self.assertFalse(result["from_cache"])
            agents = result["agents"]
            self.assertEqual(set(agents), {"claude", "agy", "codex"})
            for name, version in [("claude", "2.3.4"), ("agy", "1.2.3"), ("codex", "0.91.0")]:
                self.assertTrue(agents[name]["binary_found"])
                self.assertEqual(agents[name]["path"], str(self.root / name))
                self.assertEqual(agents[name]["version"], version)
                self.assertEqual(agents[name]["login_state"], "unknown")
                self.assertEqual(agents[name]["login_probe"]["present"], name == "codex")
                self.assertEqual(agents[name]["headless_supported"], name != "agy")
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                self.assertEqual(main(["preflight", "--state-dir", str(self.state)]), 0)
            self.assertIn("from_cache=True", stdout.getvalue())
            self.assertIn("HEADLESS", stdout.getvalue())
            cache = self.state / "preflight.json"
            self.assertNotIn("PRIVATE_", json.dumps(result) + stdout.getvalue() + cache.read_text())
            self.assertEqual(cache.stat().st_mode & 0o077, 0)
            self.assertFalse((self.state / "state.db").exists())

    def test_ttl_boundary_refresh_and_corrupt_cache(self):
        with mock.patch("mao.preflight.time.time", return_value=1000) as clock, \
                mock.patch("mao.preflight.shutil.which", return_value=None) as which:
            first = self.cli("preflight", "--ttl", "5")
            self.assertFalse(first["agents"]["agy"]["binary_found"])
            self.assertIsNone(first["agents"]["agy"]["headless_supported"])
            clock.return_value = 1004
            cached = self.cli("preflight", "--ttl", "5")
            self.assertTrue(cached["from_cache"])
            self.assertEqual(cached["cached_at"], first["cached_at"])
            self.assertEqual(which.call_count, 3)
            clock.return_value = 1005
            self.assertFalse(self.cli("preflight", "--ttl", "5")["from_cache"])
            self.assertFalse(self.cli("preflight", "--refresh")["from_cache"])
            self.assertFalse(self.cli("preflight", "--ttl", "0")["from_cache"])
            (self.state / "preflight.json").write_text("{")
            self.assertFalse(self.cli("preflight")["from_cache"])
            self.assertEqual(which.call_count, 15)
        for value in ("-1", "inf", "nan"):
            self.assertEqual(self.cli("preflight", "--ttl", value, code=2)["code"], "validation_error")

    def test_failed_cache_publication_removes_temp_file(self):
        self.state.mkdir()
        cache = self.state / "preflight.json"
        cache.write_text("previous", encoding="utf-8")
        for operation in ("json.dump", "os.replace"):
            with self.subTest(operation=operation), \
                    mock.patch("mao.preflight.shutil.which", return_value=None), \
                    mock.patch("mao.preflight." + operation, side_effect=OSError("disk full")):
                with self.assertRaisesRegex(OSError, "disk full"):
                    preflight(self.state, refresh=True)
                self.assertEqual(list(self.state.iterdir()), [cache])
                self.assertEqual(cache.read_text(encoding="utf-8"), "previous")

    def test_failed_probes_do_not_expose_exceptions_or_assume_support(self):
        with mock.patch("mao.preflight.shutil.which", side_effect=lambda name: "/bin/" + name), \
                mock.patch("mao.preflight.subprocess.run", side_effect=[
                    PermissionError("sensitive"), subprocess.TimeoutExpired("sensitive", 1),
                ] * 3):
            result = self.cli("preflight")
        self.assertNotIn("sensitive", json.dumps(result))
        for report in result["agents"].values():
            self.assertIsNone(report["version"])
            self.assertIsNone(report["headless_supported"])


class QuotaSignalTest(RoutingTest):
    def test_ordinary_logs_and_receipts_do_not_signal_quota(self):
        path = self.root / "worker.log"
        for message in (
            'File "db.py", line 429', "Ran 429 tests", "quota pool test failed",
            'File "db.py", line 429: quota pool test failed', "Ran 429 quota pool tests",
            "429", "quota", "配额池测试失败", "限流策略测试失败",
        ):
            with self.subTest(message=message):
                self.assertIsNone(classify_failure(message))
                path.write_text(message, encoding="utf-8")
                self.assertEqual(
                    classify_failure("", missing_receipt=True, log_file=str(path)),
                    ("TRUNCATION", "missing_receipt"),
                )

    def test_quota_and_http_error_signals(self):
        for message in (
            "HTTP 429", "HTTP/1.1 429", "status=429", '{"code": 429}', "API error 429",
            "429 Too Many Requests", "429 rate exceeded", "insufficient_quota",
            "quota exceeded", "quota-exceeded", "quota exhausted", "quota limit", "quota reached",
            "You exceeded your current quota", "out of quota", "rate limited",
            "rate_limit_exceeded", "RESOURCE_EXHAUSTED", "配额不足", "配额耗尽", "配额已耗尽",
            "配额超限", "请求被限流", "触发限流", "触发了限流",
        ):
            with self.subTest(message=message):
                self.assertEqual(classify_failure(message), ("QUOTA", "quota_or_rate_limit"))


class LedgerTest(RoutingTest):
    def setUp(self):
        super().setUp()
        self.store = MaoStore(self.state)
        self.store.create_run("examples", run_id="run")

    def dispatch(self, name):
        folder = self.root / f"task-{name}"
        folder.mkdir()
        brief = folder / "TASK.md"
        brief.write_text("Fixture brief")
        task = self.store.create_task("run", name, str(brief))
        return new_dispatch(self.store, task["task_id"], dispatch_id=name, read=True)["dispatch_id"]

    def worker(self, name):
        dispatch_id = self.dispatch(name)
        return self.store.register_worker(
            dispatch_id, adapter="generic", workdir=self.store.get_dispatch(dispatch_id)["task_dir"], command=["true"],
            log_file=str(self.root / (name + ".log")),
        )["worker_id"]

    def test_manual_all_classes_filtered_and_ordered(self):
        self.dispatch("review")
        for kind in FAILURE_CLASSES:
            entry = self.cli(
                "ledger", "record", "--class", kind, "--dispatch", "review", "--reason", "evidence",
            )
            self.assertEqual(entry["source"], "manual")
            self.assertEqual(entry["failure_class"], kind)
            self.assertEqual(self.cli("ledger", "list", "--class", kind)["entries"], [entry])
        listed = self.cli("ledger", "list", "--dispatch", "review")["entries"]
        self.assertEqual([row["failure_class"] for row in listed], list(reversed(FAILURE_CLASSES)))
        self.assertEqual(self.cli("ledger", "list", "--limit", "1")["entries"], listed[:1])
        self.cli("ledger", "record", "--class", "OTHER", "--reason", "bad", code=2)
        self.cli("ledger", "record", "--class", "INFRA", "--reason", "x", "--dispatch", "none", code=3)
        self.assertEqual(len(self.store.list_failures()), 5)

    def test_claimed_settlements_preserve_breaker_and_skip_duplicates(self):
        for name, reason, expected in [
            ("spawn", "spawn_failed", "INFRA"), ("crash", "supervisor_crashed", "INFRA"),
            ("start", "startup_timeout", "TRUNCATION"), ("late", "timeout", "TRUNCATION"),
        ]:
            worker = self.worker(name)
            settled = self.store.settle_worker_and_dispatch(
                worker, "timed_out" if name == "late" else "exited",
                termination_reason=reason,
            )
            self.assertEqual(settled["dispatch"]["status"], "unverified")
            self.assertEqual(settled["dispatch"]["failure_count"], 1)
            self.assertFalse(self.store.settle_worker_and_dispatch(worker, "exited")["claimed_worker"])
            rows = self.store.list_failures(dispatch_id=name)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["failure_class"], expected)
            self.assertEqual(rows[0]["source"], "settlement")

    def test_exit_without_receipt_uses_specific_log_signal_if_available(self):
        for name, log, expected in [
            ("rate", "HTTP 429 Too Many Requests PRIVATE", "QUOTA"),
            ("denied", "Permission denied: PRIVATE", "INFRA"),
            ("missing", "incomplete", "TRUNCATION"),
            ("unsafe", None, "TRUNCATION"),
        ]:
            worker = self.worker(name)
            path = self.root / (name + ".log")
            if log is None:
                path.symlink_to(self.root / "rate.log")
            else:
                path.write_text(log)
            result = settle_exited_worker(self.store, worker_id=worker, exit_code=1)
            self.assertEqual(result["dispatch"]["status"], "unverified")
            rows = self.store.list_failures(dispatch_id=name)
            self.assertEqual(rows[0]["failure_class"], expected)
            self.assertNotIn("PRIVATE", json.dumps(rows))

    def test_directory_log_does_not_prevent_settlement(self):
        worker = self.worker("directory")
        (self.root / "directory.log").mkdir()
        result = settle_exited_worker(self.store, worker_id=worker, exit_code=1)
        self.assertEqual(result["dispatch"]["status"], "unverified")
        rows = self.store.list_failures(dispatch_id="directory")
        self.assertEqual([row["failure_class"] for row in rows], ["TRUNCATION"])

    def test_log_safety_error_does_not_prevent_settlement(self):
        worker = self.worker("refused")
        with mock.patch("mao.failures.open_regular_nofollow", side_effect=SafetyError("refused")):
            result = settle_exited_worker(self.store, worker_id=worker, exit_code=1)
        self.assertEqual(result["dispatch"]["status"], "unverified")
        rows = self.store.list_failures(dispatch_id="refused")
        self.assertEqual([row["failure_class"] for row in rows], ["TRUNCATION"])

    def test_worker_receipt_text_does_not_supply_a_failure_signal(self):
        for name, status, message in (
            ("quota", "failed", "reported API error 429"),
            ("infra", "failed", "reported permission denied"),
            ("late", "failed", "reported operation timed out"),
            ("ok", "succeeded", "reported HTTP 429 fixed"),
        ):
            dispatch_id = self.dispatch(name)
            claim_receipt(self.store, dispatch_id, status, message)
            self.assertEqual(self.store.get_dispatch(dispatch_id)["failure_count"], 0)
            self.assertFalse(self.store.list_failures(dispatch_id=dispatch_id))

    def test_ledger_rolls_back_with_settlement(self):
        worker = self.worker("retry")
        with self.assertRaises(RuntimeError):
            with self.store._connect(write=True):
                self.store.settle_worker_and_dispatch(worker, "exited", termination_reason="spawn_failed")
                self.assertEqual(self.store.list_failures()[0]["failure_class"], "INFRA")
                raise RuntimeError("rollback")
        self.assertEqual(self.store.get_dispatch("retry")["status"], "created")
        self.assertEqual(self.store.list_failures(), [])

    def v6_fixture(self):
        # v7 only adds three tables and their indexes. Strip all of them to get
        # a populated v6 WAL database, including provenance and a real receipt.
        task = self.store.create_task("run", "legacy", str(self.root / "TASK.md"))
        archived_dispatch(self.store, task["task_id"], dispatch_id="legacy")
        archived_worker(self.store, "legacy")
        archived_receipt(self.store, "legacy", summary="original")
        self.store.send_message("run", "worker_done", dispatch_id="legacy", task_id=task["task_id"])
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.executescript("""
                DROP TABLE failure_ledger;
                DROP TABLE pool_reservations;
                DROP TABLE quota_pools;
                PRAGMA user_version = 6;
            """)
            return self.snapshot(conn)

    @staticmethod
    def snapshot(conn):
        return {
            table: conn.execute(f"SELECT * FROM {table}").fetchall()
            for table in ("runs", "tasks", "dispatches", "workers", "receipts", "messages")
        }

    def test_v6_migration_preserves_rows_and_is_idempotent(self):
        original = self.v6_fixture()
        self.assertTrue(all(original.values()))
        dry_run = MaoStore.inspect_upgrade_conflicts(self.state)
        self.assertEqual(dry_run["schema_version"], 6)
        self.assertEqual(dry_run["missing_tables"], ["failure_ledger", "pool_reservations", "quota_pools"])
        upgraded = MaoStore(self.state)
        entry = upgraded.record_failure("QUALITY", "review result", dispatch_id="legacy")
        upgraded.create_pool("demo", 1)
        upgraded.reserve_pool("demo", "plan")
        reopened = MaoStore(self.state)
        self.assertEqual(reopened.list_failures(), [entry])
        self.assertEqual(reopened.get_pool("demo")["active_units"], 1)
        with closing(sqlite3.connect(reopened.db_path)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(self.snapshot(conn), original)
        self.assertTrue(MaoStore.inspect_upgrade_conflicts(self.state)["already_current"])

    def test_incomplete_migration_never_stamps_version_and_recovery_works(self):
        original = self.v6_fixture()
        incomplete = tuple(sql for sql in _SCHEMA_STATEMENTS if "idx_pool_active" not in sql)
        with mock.patch("mao.db._SCHEMA_STATEMENTS", incomplete), self.assertRaises(MaoError):
            MaoStore(self.state)
        before = MaoStore.inspect_upgrade_conflicts(self.state)
        self.assertEqual(before["schema_version"], 6)
        self.assertEqual(len(before["missing_tables"]), 3)
        self.assertEqual(self.cli("db", "recover-upgrade")["schema_version"], SCHEMA_VERSION)
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            self.assertEqual(self.snapshot(conn), original)


class PoolTest(RoutingTest):
    def test_cli_replay_lane_limit_cooldown_and_release(self):
        pool = self.cli("pool", "create", "--id", "shared", "--max-lanes", "2")
        self.assertEqual(self.cli("pool", "list")["pools"], [pool])
        args = ("pool", "reserve", "shared", "--plan-id", "one", "--units", "2")
        first = self.cli(*args)
        self.assertFalse(first["replayed"])
        self.assertEqual(self.cli(*args), dict(first, replayed=True))
        self.assertEqual(self.cli("pool", "show", "shared")["active_units"], 2)
        self.cli("pool", "reserve", "shared", "--plan-id", "one", code=5)
        other = ("pool", "reserve", "shared", "--plan-id", "two")
        self.assertEqual(self.cli(*other, code=6)["details"]["reason"], "lane_limit")
        cooling = self.cli("pool", "cooldown", "shared", "--seconds", "60")
        self.assertEqual(self.cli(*args), dict(first, replayed=True))
        release = ("pool", "release", "shared", "--plan-id", "one")
        released = self.cli(*release)
        self.assertTrue(released["released_at"])
        self.assertEqual(self.cli(*release), dict(released, replayed=True))
        self.assertEqual(self.cli(*args), dict(released, replayed=True))
        self.assertEqual(self.cli("pool", "show", "shared")["active_units"], 0)
        error = self.cli(*other, code=6)
        self.assertEqual(error["code"], "blocked")
        self.assertEqual(error["details"]["reason"], "cooldown")
        self.assertEqual(error["details"]["cooldown_until"], cooling["cooldown_until"])
        self.assertIsNone(self.cli("pool", "cooldown", "shared", "--seconds", "0")["cooldown_until"])
        self.assertFalse(self.cli(*other)["replayed"])

    def test_cooldown_expires_and_pool_identity_is_independent(self):
        store = MaoStore(self.state)
        store.create_pool("a", 1)
        store.create_pool("b", 1)
        store.cooldown_pool("a", 60)
        with self.assertRaises(BlockedError):
            store.reserve_pool("a", "one")
        self.assertFalse(store.reserve_pool("b", "one")["replayed"])

        class Later(datetime):
            @classmethod
            def now(cls, tz=None):
                return super().now(tz) + timedelta(seconds=61)

        with mock.patch("mao.db.datetime", Later):
            self.assertFalse(store.reserve_pool("a", "one")["replayed"])

    def test_wave_cap_counts_released_units_and_replays_only_once(self):
        store = MaoStore(self.state)
        store.create_pool("p", 1, per_wave_cap=2)
        for plan in ("one", "two"):
            store.reserve_pool("p", plan, wave_id="w")
            store.reserve_pool("p", plan, wave_id="w")
            store.release_pool("p", plan)
        with self.assertRaises(BlockedError) as ctx:
            store.reserve_pool("p", "three", wave_id="w")
        self.assertEqual(ctx.exception.details["reason"], "wave_cap")
        with self.assertRaises(ConflictError):
            store.reserve_pool("p", "one", wave_id="next")
        self.assertFalse(store.reserve_pool("p", "three", wave_id="next")["replayed"])

    def test_concurrent_reservations_serialize_on_last_lane(self):
        store = MaoStore(self.state)
        for pool, plans, expected in [
            ("race", ["a", "b"], ["lane_limit", "reserved"]),
            ("retry", ["a", "a"], ["replayed", "reserved"]),
        ]:
            store.create_pool(pool, 1)
            barrier = threading.Barrier(2, timeout=5)

            def attempt(plan):
                barrier.wait()
                try:
                    row = store.reserve_pool(pool, plan)
                    return "replayed" if row["replayed"] else "reserved"
                except BlockedError as exc:
                    return exc.details["reason"]

            with ThreadPoolExecutor(max_workers=2) as executor:
                self.assertCountEqual(list(executor.map(attempt, plans)), expected)
            self.assertEqual(store.get_pool(pool)["active_units"], 1)

    def test_reject_invalid_units_and_unknown_reservations(self):
        self.cli("pool", "create", "--id", "invalid", "--max-lanes", "0", code=2)
        self.cli("pool", "create", "--id", "p", "--max-lanes", "1")
        self.cli("pool", "reserve", "p", "--plan-id", "one", "--units", "-1", code=2)
        self.cli("pool", "cooldown", "p", "--seconds", "-1", code=2)
        self.cli("pool", "release", "p", "--plan-id", "missing", code=3)
        self.assertEqual(self.cli("pool", "show", "p")["active_units"], 0)
