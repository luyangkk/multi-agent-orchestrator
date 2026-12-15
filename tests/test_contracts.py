"""Coordinator-only acceptance on disposable trees and state databases."""

from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from unittest import mock

from mao.contract_runner import OUTPUT_LIMIT
from mao.db import MaoStore, _SCHEMA_STATEMENTS
from mao.errors import MaoError
from tests.test_general_routing import RoutingTest


def checksum(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def check(program="from pathlib import Path; raise SystemExit(not Path('done').exists())", **options):
    return {"argv": [sys.executable, "-c", program], **options}


class ContractTest(RoutingTest):
    def setUp(self):
        super().setUp()
        # The suite can itself be launched as a worker. Simulate a separate coordinator.
        env = mock.patch.dict(os.environ, {"PATH": os.defpath}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.work = self.root / "work"
        self.work.mkdir()
        self.spec = self.root / "contract.json"
        self.protected = self.work / "accept.py"
        self.protected.write_text("original")
        self.done = self.work / "done"
        self.store = MaoStore(self.state)
        self.store.create_run("test", run_id="run")
        self.task = self.store.create_task("run", "task", str(self.root / "TASK.md"))["task_id"]

    def create(self, *args, name="first", code=0, **options):
        spec = dict({"checks": [check()], "protected_paths": ["accept.py"]}, **options)
        self.spec.write_text(json.dumps(spec))
        return self.cli(
            "contract", "create", "--id", name, "--task", self.task,
            "--root", str(self.work), "--spec-file", str(self.spec), *args, code=code,
        )

    def verify(self, *args, code=0):
        return self.cli("contract", "verify", "first", *args, code=code)

    def test_versions_are_immutable_and_hash_covers_binding_and_baseline(self):
        original = self.create(risk="low", allow_review_debt=True)
        self.assertEqual(original, self.cli("contract", "show", "first"))
        payload = {k: v for k, v in original.items() if k not in ("evidence", "superseded_by", "contract_hash")}
        self.assertEqual(original["contract_hash"], checksum(payload))
        self.create(code=5)
        self.cli("contract", "update", "first", code=2)
        self.cli("contract", "verify", "first", "--verdict", "verified", code=2)
        newer = self.create("--supersedes", "first", name="second")
        self.assertEqual(newer["supersedes"], "first")
        self.assertNotEqual(original["contract_hash"], newer["contract_hash"])
        self.assertEqual(self.cli("contract", "show", "first"), dict(original, superseded_by="second"))
        rows = self.cli("contract", "list", "--task", self.task)["contracts"]
        self.assertEqual([r["contract_id"] for r in rows], ["second", "first"])
        self.verify(code=5)
        self.create("--supersedes", "first", name="third", code=5)

    def test_vacuous_and_mixed_checks(self):
        green = check("raise SystemExit(17)", expected_exit=17)
        self.assertTrue(self.create(checks=[green])["checks"][0]["vacuous"])
        evidence = self.verify()
        self.assertEqual(evidence["verdict"], "unverified")
        self.assertIn("all_checks_vacuous", evidence["reasons"])
        self.create(name="mixed", checks=[green, check()])
        self.done.touch()
        mixed = self.cli("contract", "verify", "mixed")
        self.assertEqual([c["vacuous"] for c in mixed["checks"]], [True, False])
        self.assertEqual(mixed["verdict"], "verified")
        self.assertFalse(self.store.list_failures())

    def test_validation_before_execution_and_no_path_traversal(self):
        first = check("from pathlib import Path; Path('done').touch()")
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "file").write_text("external")
        (self.work / "link").symlink_to(outside)
        (self.work / "file").symlink_to(outside / "file")
        for invalid in [
            {"argv": "echo no"}, {"argv": []}, {"argv": [""]}, {"argv": ["cat", 1]},
            {"argv": ["sh", "-c", "true"]}, check(timeout_sec=0), check(timeout_sec=float("nan")),
            check(expected_exit=True), check(cwd="../work"), check(cwd="link"),
            check(cwd=str(outside)), check(cwd="missing"), check(unrecognized=True),
        ]:
            with self.subTest(invalid=invalid):
                self.create(checks=[first, invalid], code=2)
        for paths in [["missing"], ["link/file"], ["file"], ["../outside/file"], ["."], "accept.py"]:
            with self.subTest(paths=paths):
                self.create(checks=[first], protected_paths=paths, code=2)
        self.create(checks=[], code=2)
        self.create(risk="medium", allow_review_debt=True, code=2)
        self.assertFalse(self.done.exists())
        self.assertEqual(self.cli("contract", "list")["contracts"], [])

    def test_worker_cannot_create_verify_or_recheck(self):
        with mock.patch.dict(os.environ, MAO_DISPATCH_ID="bound"):
            self.create(code=7)
        self.create()
        with mock.patch.dict(os.environ, MAO_TASK_ID=self.task):
            self.verify(code=7)
            self.cli("contract", "recheck", "first", code=7)
        self.assertIsNone(self.cli("contract", "show", "first")["evidence"])

    def test_protected_tamper_between_dispatch_and_receipt_is_a_violation(self):
        self.create()
        self.store.create_dispatch(self.task, dispatch_id="author")
        self.protected.write_text("changed")
        self.store.record_receipt("author", "succeeded", "work")
        evidence = self.verify("--dispatch", "author")
        self.assertEqual(evidence["verdict"], "refuted")
        self.assertTrue(evidence["protected_paths"][0]["attributable"])
        self.assertEqual(evidence["checks"][0]["status"], "skipped")
        ledger = self.cli("ledger", "list", "--dispatch", "author")["entries"]
        self.assertEqual([entry["failure_class"] for entry in ledger], ["CONTRACT_VIOLATION"])
        self.assertIn(evidence["evidence_hash"], ledger[0]["reason"])

    def test_protected_deletion_in_open_window(self):
        self.store.create_dispatch(self.task, dispatch_id="bound")
        self.create("--dispatch", "bound")
        self.protected.unlink()
        result = self.verify()
        self.assertEqual(result["verdict"], "refuted")
        self.assertEqual(result["protected_paths"][0]["error"], "missing")
        self.assertEqual(self.store.list_failures()[0]["failure_class"], "CONTRACT_VIOLATION")

    def test_post_dispatch_change_is_not_a_violation(self):
        self.store.create_dispatch(self.task, dispatch_id="bound")
        self.create("--dispatch", "bound")
        self.verify("--dispatch", "other", code=2)
        self.store.record_receipt("bound", "succeeded", "work")
        time.sleep(0.02)
        self.protected.write_text("edited by reviewer")
        result = self.verify()
        self.assertEqual(result["verdict"], "unverified")
        self.assertFalse(result["protected_paths"][0]["attributable"])
        self.assertFalse(self.store.list_failures())

    def test_unbound_change_and_symlink_replacement_do_not_run_untrusted_file(self):
        self.create(checks=[check("from pathlib import Path; exec(Path('accept.py').read_text())")])
        other = self.root / "other"
        other.write_text("from pathlib import Path; Path('done').touch()")
        self.protected.unlink()
        self.protected.symlink_to(other)
        result = self.verify()
        self.assertEqual(result["verdict"], "unverified")
        self.assertIsNone(result["protected_paths"][0]["sha256"])
        self.assertFalse(self.done.exists())
        self.assertFalse(self.store.list_failures())

    def test_non_vacuous_failure_and_ledger_are_atomic(self):
        self.create()
        other = self.store.create_task("run", "other", "TASK.md")["task_id"]
        self.store.create_dispatch(other, dispatch_id="wrong")
        self.verify("--dispatch", "wrong", code=2)
        self.store.create_dispatch(self.task, dispatch_id="bound")
        with mock.patch.object(MaoStore, "record_failure", side_effect=sqlite3.OperationalError):
            self.verify("--dispatch", "bound", code=1)
        self.assertIsNone(self.cli("contract", "show", "first")["evidence"])
        result = self.verify("--dispatch", "bound")
        self.assertEqual(result["verdict"], "refuted")
        self.assertIn("check_0_failed", result["reasons"])
        rows = self.store.list_failures(dispatch_id="bound")
        self.assertEqual([entry["failure_class"] for entry in rows], ["QUALITY"])
        self.assertIn(result["evidence_hash"], rows[0]["reason"])

    def test_timeout_kills_child_holding_pipe_after_leader_exits(self):
        child = "import time; from pathlib import Path; time.sleep(1); Path('escaped').touch()"
        command = (
            "import subprocess, sys; from pathlib import Path; "
            "Path('done').exists() or sys.exit(1); "
            f"subprocess.Popen([sys.executable, '-c', {child!r}]); print('spawned')"
        )
        self.create(checks=[check(command, timeout_sec=0.4)])
        self.done.touch()
        result = self.verify()
        self.assertEqual(result["verdict"], "unverified")
        self.assertEqual(result["checks"][0]["status"], "timeout")
        self.assertEqual(result["checks"][0]["output"].strip(), "spawned")
        self.assertIn("check_0_timeout", result["reasons"])
        time.sleep(1)
        self.assertFalse((self.work / "escaped").exists())
        self.assertFalse(self.store.list_failures())

    def test_check_errors_and_inconclusive_baseline_cannot_establish_quality(self):
        command = self.work / "check"
        self.create(checks=[{"argv": ["./check"]}])
        command.write_text(f"#!{sys.executable}\nraise SystemExit(0)\n")
        command.chmod(0o700)
        result = self.verify()
        self.assertEqual(result["verdict"], "unverified")
        self.assertIn("check_0_baseline_error", result["reasons"])
        self.assertEqual(result["checks"][0]["status"], "passed")
        command.unlink()
        self.assertEqual(self.verify()["checks"][0]["status"], "error")
        self.assertFalse(self.store.list_failures())

    def test_argv_literal_clean_environment_stdin_and_output_limit(self):
        secrets = {f"Example_{word}_suffix": "sentinel" for word in (
            "kEy", "TOKEN", "secret", "password", "AUTH", "credential", "private",
            "Bearer", "session", "cookIE", "other",
        )}
        literal = "$(touch injected); echo $HOME"
        command = (
            "import os, sys; from pathlib import Path; "
            f"assert sys.argv[1] == {literal!r}; assert sys.stdin.read() == ''; "
            "assert not any(k.startswith('Example_') for k in os.environ); "
            "assert not Path(os.environ['HOME'], 'inherited').exists(); "
            "sys.stderr.write('a' * 500000); "
            "sys.exit(not Path('done').exists())"
        )
        (self.root / "inherited").touch()
        with mock.patch.dict(os.environ, secrets, HOME=str(self.root)):
            contract = self.create(checks=[{"argv": [sys.executable, "-c", command, literal]}])
            self.done.touch()
            result = self.verify()
        self.assertEqual(result["verdict"], "verified")
        self.assertFalse((self.work / "injected").exists())
        for item in (contract["checks"][0]["baseline"], result["checks"][0]):
            self.assertTrue(item["truncated"])
            self.assertEqual(item["output"], "a" * OUTPUT_LIMIT)
            self.assertEqual(item["output_sha256"], hashlib.sha256(b"a" * OUTPUT_LIMIT).hexdigest())

    def test_cwd_swapped_for_external_symlink_after_creation(self):
        cwd = self.work / "sub"
        cwd.mkdir()
        self.create(checks=[check(cwd="sub")])
        outside = self.root / "external"
        outside.mkdir()
        (outside / "done").touch()
        cwd.rmdir()
        cwd.symlink_to(outside)
        result = self.verify()
        self.assertEqual(result["verdict"], "unverified")
        self.assertEqual(result["checks"][0]["status"], "error")

    def test_verified_evidence_chain_and_drift_is_sticky(self):
        self.cli("contract", "create", "--root", str(self.work), code=2)
        created = self.create()
        self.cli("contract", "recheck", "first", code=5)
        self.done.touch()
        result = self.verify()
        self.assertEqual(result["verdict"], "verified")
        self.assertEqual(result["contract_hash"], created["contract_hash"])
        self.assertEqual(result["protected_paths"][0]["sha256"], hashlib.sha256(b"original").hexdigest())
        self.assertFalse(result["protected_paths"][0]["changed"])
        self.assertEqual(len(result["tree_hash"]), 64)
        item = result["checks"][0]
        self.assertEqual((item["status"], item["exit_code"], item["vacuous"]), ("passed", 0, False))
        self.assertGreater(item["duration_ms"], 0)
        self.assertEqual(len(item["output_sha256"]), 64)
        self.assertEqual(result["evidence_hash"], checksum({k:v for k,v in result.items() if k != "evidence_hash"}))
        for excluded in (".git", ".mao"):
            (self.work / excluded).mkdir()
            (self.work / excluded / "ignored").touch()
        self.assertEqual(self.cli("contract", "recheck", "first"), result)
        self.done.unlink()
        self.protected.write_text("different")
        (self.work / "added").touch()
        drift = self.cli("contract", "recheck", "first")
        self.assertEqual(drift["verdict"], "unverified")
        self.assertEqual(drift["drift"]["changed_paths"], ["accept.py", "added", "done"])
        self.assertTrue(drift["drift"]["detected_at"])
        self.assertEqual(drift["previous_evidence_hash"], result["evidence_hash"])
        self.assertEqual(self.cli("contract", "show", "first")["evidence"], drift)
        self.assertEqual(self.protected.read_text(), "different")
        self.protected.write_text("original")
        (self.work / "added").unlink()
        self.done.touch()
        self.assertEqual(self.cli("contract", "recheck", "first")["verdict"], "unverified")
        self.assertEqual(self.verify()["verdict"], "verified")
        self.assertFalse(self.store.list_failures())

    def test_tampered_db_payloads_fail_closed(self):
        self.create()
        self.done.touch()
        self.verify()
        for table, column in (
            ("contract_evidence", "tree_json"), ("contract_evidence", "evidence_json"),
            ("contracts", "content_json"),
        ):
            with self.subTest(column=column), closing(sqlite3.connect(self.store.db_path)) as conn:
                original = conn.execute(f"SELECT {column} FROM {table}").fetchone()[0]
                conn.execute(f"UPDATE {table} SET {column} = ?", ("{}",))
                conn.commit()
                self.cli("contract", "show", "first", code=7)
                self.verify(code=7)
                conn.execute(f"UPDATE {table} SET {column} = ?", (original,))
                conn.commit()

    def test_check_edits_protected_file_no_author_blame_or_second_execution(self):
        edit = check(
            "from pathlib import Path; import sys; "
            "Path('done').exists() or sys.exit(1); Path('accept.py').write_text('check edit')"
        )
        self.create(checks=[edit, check()])
        self.store.create_dispatch(self.task, dispatch_id="author")
        self.done.touch()
        result = self.verify("--dispatch", "author")
        self.assertEqual(result["verdict"], "unverified")
        self.assertEqual(result["checks"][1]["status"], "skipped")
        self.assertFalse(self.store.list_failures())

    def test_custom_state_dir_is_excluded_and_snapshot_errors_downgrade(self):
        self.state = self.work / "custom-state"
        self.store = MaoStore(self.state)
        self.store.create_run("example", run_id="r")
        self.task = self.store.create_task("r", "one", "TASK.md")["task_id"]
        self.create()
        self.done.touch()
        verified = self.verify()
        self.assertEqual(verified["verdict"], "verified")
        self.assertEqual(self.cli("contract", "recheck", "first"), verified)
        self.work.joinpath("other").touch()
        with mock.patch("mao.contracts.snapshot", side_effect=PermissionError):
            self.assertEqual(self.cli("contract", "recheck", "first")["verdict"], "unverified")
        self.assertEqual(self.cli("contract", "recheck", "first")["verdict"], "unverified")


class ContractMigrationTest(RoutingTest):
    def setUp(self):
        super().setUp()
        store = MaoStore(self.state)
        store.create_run("legacy", run_id="run")
        task = store.create_task("run", "task", "TASK.md")
        store.create_dispatch(task["task_id"], dispatch_id="old")
        store.record_receipt("old", "succeeded", "existing receipt")
        store.record_failure("INFRA", "legacy", dispatch_id="old")
        store.create_pool("existing", 1)
        store.reserve_pool("existing", "reserved")
        self.db = store.db_path
        with closing(sqlite3.connect(self.db)) as conn:
            conn.executescript("""
                DROP TABLE contract_evidence;
                DROP TABLE contracts;
                PRAGMA user_version = 7;
            """)
            self.rows = {
                table: conn.execute(f"SELECT * FROM {table}").fetchall()
                for (table,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }

    def assert_upgraded(self):
        with closing(sqlite3.connect(self.db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 8)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            for table, rows in self.rows.items():
                self.assertEqual(conn.execute(f"SELECT * FROM {table}").fetchall(), rows)
        self.assertTrue(MaoStore.inspect_upgrade_conflicts(self.state)["already_current"])

    def test_v7_preserves_all_rows_and_is_idempotent(self):
        MaoStore(self.state)
        self.assert_upgraded()
        MaoStore(self.state)
        self.assert_upgraded()

    def test_v7_failure_rolls_back_before_stamp_then_recovery_succeeds(self):
        partial = tuple(sql for sql in _SCHEMA_STATEMENTS if "idx_contract_evidence" not in sql)
        with mock.patch("mao.db._SCHEMA_STATEMENTS", partial), self.assertRaises(MaoError):
            MaoStore(self.state)
        info = MaoStore.inspect_upgrade_conflicts(self.state)
        self.assertEqual(info["schema_version"], 7)
        self.assertEqual(info["missing_tables"], ["contract_evidence", "contracts"])
        self.cli("db", "recover-upgrade")
        self.assert_upgraded()
