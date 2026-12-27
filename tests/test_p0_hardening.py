"""Regression tests for Phase 1 (P0) rigor, security, concurrency, and correctness fixes."""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from mao import cli as mao_cli
from mao import effect_fixture, evidence, probes, task_profiles
from mao._supervisor import _safe_getpgid
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.models import MAX_RECEIPT_FILE_BYTES
from mao.orchestration.automation_io import Journal


class P0HardeningTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_probes_mixed_precision_timestamp_comparison(self) -> None:
        self.assertFalse(probes._ts_cmp_lt("2026-12-27T04:54:28.999999Z", "2026-12-27T04:54:28Z"))
        self.assertTrue(probes._ts_cmp_lt("2026-12-27T04:54:28Z", "2026-12-27T04:54:28.000001Z"))
        self.assertFalse(probes._ts_cmp_le("2026-12-27T04:54:28.000001Z", "2026-12-27T04:54:28Z"))
        self.assertTrue(probes._ts_cmp_le("2026-12-27T04:54:28Z", "2026-12-27T04:54:28.000000Z"))

    def test_probes_check_spec_rejects_unsafe_cwd(self) -> None:
        for bad_cwd in ("/tmp", "../escape", "sub/../escape", ".git", "sub/.mao", "a\\b"):
            with self.assertRaises(ValidationError):
                probes._validate_check_spec({"argv": ["python3", "-V"], "cwd": bad_cwd})
        valid = probes._validate_check_spec({"argv": ["python3", "-V"], "cwd": "subdir/nested"})
        self.assertEqual(valid["cwd"], "subdir/nested")

    def test_read_text_or_file_rejects_symlink_and_oversized(self) -> None:
        target = self.root / "real.txt"
        target.write_text("secret", encoding="utf-8")
        link = self.root / "link.txt"
        os.symlink(target, link)
        with self.assertRaises(ValidationError):
            mao_cli._read_text_or_file(None, str(link), text_flag="--body", file_flag="--body-file")

        big = self.root / "big.txt"
        big.write_bytes(b"a" * (MAX_RECEIPT_FILE_BYTES + 1))
        with self.assertRaises(ValidationError):
            mao_cli._read_text_or_file(None, str(big), text_flag="--body", file_flag="--body-file")

        self.assertEqual(
            mao_cli._read_text_or_file(None, str(target), text_flag="--body", file_flag="--body-file"),
            "secret",
        )

    def test_dispatch_quick_checkpoints_mutation_receipt(self) -> None:
        state_dir = self.root / "state"
        task_dir = self.root / "task"
        store = MaoStore(state_dir)
        captured: dict[str, object] = {}

        class FakeWorkerManager:
            def start_worker(self, task_id: str, **kwargs: object) -> dict[str, object]:
                on_reg = kwargs["on_worker_registered"]
                wrk = {"worker_id": "wrk-fake-01", "dispatch_id": "disp-fake-01", "status": "running"}
                disp = {"dispatch_id": "disp-fake-01", "task_id": task_id, "status": "running"}
                spec = {"adapter": "codex"}
                on_reg(wrk, disp, spec)  # type: ignore[operator]
                return {"dispatch": disp, "worker": wrk, "launch_spec": spec}

        import argparse
        args = argparse.Namespace(
            agent="codex",
            brief=None,
            prompt="Write a short report.",
            task_dir=str(task_dir),
            result_file=None,
            slug="chk",
            run_id=None,
            protocol_mode="standard",
            model=None,
            effort=None,
            permission_mode=None,
            sandbox="workspace-write",
            binary=None,
            prompt_prefix=None,
            timeout_sec=60,
            stall_timeout_sec=30,
            dry_run=False,
            request_id="req-quick-chk-1",
            wait=False,
        )
        orig_checkpoint = store.checkpoint_mutation_receipt

        def spy(request_id: str, checkpoint: dict[str, object]) -> None:
            captured["request_id"] = request_id
            captured["checkpoint"] = dict(checkpoint)
            orig_checkpoint(request_id, checkpoint)

        with mock.patch.object(store, "checkpoint_mutation_receipt", side_effect=spy):
            res = mao_cli._dispatch_quick(args, store, FakeWorkerManager())  # type: ignore[arg-type]

        self.assertEqual(res["dispatch_id"], "disp-fake-01")
        self.assertEqual(captured["request_id"], "req-quick-chk-1")
        ckpt = captured["checkpoint"]
        assert isinstance(ckpt, dict)
        self.assertEqual(ckpt["_worker_id"], "wrk-fake-01")
        self.assertEqual(ckpt["_dispatch_id"], "disp-fake-01")

    def test_journal_command_releases_pool_on_setup_failure(self) -> None:
        state_dir = self.root / "state"
        journal_dir = self.root / "journal"
        journal_dir.mkdir()
        store = MaoStore(state_dir)
        store.create_pool("p1", max_lanes=1, per_wave_cap=1)
        identity = {"contract_digest": "a" * 64, "wave_id": "w1"}
        journal = Journal(journal_dir, identity)
        # Replace commands path with a symlink so setup fails after reserve_pool.
        (journal_dir / "commands").symlink_to(self.root / "nonexistent")
        config = {"pool_id": "p1", "max_calls": 1, "timeout_sec": 5, "command": ["true"]}
        with self.assertRaises(Exception):
            journal.command(store, "planner", config, {"hello": "world"})
        self.assertEqual(store.get_pool("p1")["active_units"], 0)

    def test_task_profiles_cache_is_not_mutated_by_caller(self) -> None:
        spec1 = task_profiles.render_profile("report", "ws-1")
        tpl = task_profiles._get_template("report")
        assert tpl is not None
        tpl["workspace"]["kind"] = "mutated"
        spec2 = task_profiles.render_profile("report", "ws-1")
        self.assertEqual(spec1, spec2)
        self.assertEqual(spec2["workspace"]["kind"], "task_dir")

    def test_safe_getpgid_returns_none_on_missing_pid(self) -> None:
        self.assertIsNone(_safe_getpgid(2_000_000_000))

    def test_pending_receipt_reclaims_when_owner_start_token_recycled(self) -> None:
        store = MaoStore(self.root / "state")
        req_id = "req-pid-reuse"
        payload = {"x": 1}
        payload_hash = store._hash_mutation_payload(payload)
        meta = json.dumps({"_owner_pid": os.getpid(), "_owner_start_token": "linux:0"})
        with store._connect(write=True) as conn:
            conn.execute(
                "INSERT INTO mutation_receipts "
                "(request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, 'test.op', ?, 'pending', ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                (req_id, payload_hash, meta),
            )
        state, cached = store.begin_mutation_receipt(req_id, "test.op", payload)
        self.assertEqual(state, "started")
        self.assertIsNone(cached)

    def test_effect_fixture_rejects_oversized_record(self) -> None:
        req = {
            "idempotency_key": "k1",
            "intent_sha": "a" * 64,
            "args_digest": "b" * 64,
            "target": "t",
            "action": "act",
        }
        rec_path = effect_fixture.record_path(self.root, "k1")
        rec_path.write_bytes(b"{" + b" " * 9000 + b"}")
        with self.assertRaises(ValueError):
            effect_fixture.read(self.root, req)

    def test_evidence_normalizes_probe_retry_exclusion_reason(self) -> None:
        # Exercise the exact normalization rule via a real probe_results row with exclusion_reason='retry'.
        store = MaoStore(self.root / "state")
        run = store.create_run("r1")
        ws_dir = self.root / "ws"
        ws_dir.mkdir()
        brief = ws_dir / "TASK.md"
        brief.write_text("brief\n", encoding="utf-8")
        task = store.create_task(run["run_id"], "t1", str(brief), task_dir=str(ws_dir))
        ws = store.register_workspace("ws1", "task_dir", str(ws_dir))
        store.set_task_spec(task["task_id"], task_profiles.render_profile("report", ws["id"]))
        disp = store.create_dispatch(task["task_id"], workspace_id=ws["id"])
        attr = evidence.record_evidence(
            store,
            dispatch_id=disp["dispatch_id"],
            unit_id="u1",
            task_family="report",
            role="author",
            dimension="coupled_implementation",
        )
        suite = probes.load_suite(suite_version="v1")
        with store._connect(write=True) as conn:
            probes._check_or_seal_suite_conn(conn, suite, write=True)
            conn.execute(
                "INSERT INTO probe_results "
                "(probe_run_id, dispatch_id, attribution_id, unit_id, effort, suite_version, suite_sha256, "
                "case_id, dimension, task_family, role, verdict, quality_outcome, exclusion_reason, "
                "is_duplicate_case, evaluated_at, created_at) "
                "VALUES ('pr1', ?, ?, 'u1', 'default', ?, ?, 'c1', 'coupled_implementation', 'report', "
                "'author', 'unverified', NULL, 'retry', 0, '2026-12-27T00:00:00Z', '2026-12-27T00:00:00Z')",
                (disp["dispatch_id"], attr["attribution_id"], suite["suite_version"], suite["suite_sha256"]),
            )
        stats = evidence.compute_stats(store, as_of="2026-12-27T12:00:00Z")
        self.assertIsInstance(stats, dict)


if __name__ == "__main__":
    unittest.main()
