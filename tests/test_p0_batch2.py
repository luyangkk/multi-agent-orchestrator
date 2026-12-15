"""Regression tests for mao P0 fixes Batch 2 (P0-06, P0-08)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from mao._supervisor import run_supervisor
from mao.adapters import render_launch_spec
from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, ValidationError
from mao.models import SCHEMA_VERSION, utc_today_str
from mao.worker import WorkerManager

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

    def test_p0_06_fresh_state_dir_cannot_adopt_prior_run_receipt(self) -> None:
        """Exact probe_p0_06 scenario: fresh state_b on same task_dir & slug must not adopt state_a receipt."""
        state_a = self.tmp_dir / "state_a"
        state_b = self.tmp_dir / "state_b"
        shared_task_dir = self.tmp_dir / "shared_workspace"
        shared_task_dir.mkdir(parents=True, exist_ok=True)
        brief = shared_task_dir / "TASK.md"
        brief.write_text("# Brief A\n", encoding="utf-8")

        store_a = MaoStore(state_a)
        wm_a = WorkerManager(store_a)
        run_a = store_a.create_run("run-a", "first run")
        task_a = store_a.create_task(
            run_a["run_id"], "refresh", str(brief), task_dir=str(shared_task_dir)
        )
        writer_a = (
            "import json, os, pathlib; "
            "pathlib.Path(os.environ['MAO_RECEIPT_FILE']).write_text(json.dumps({"
            "'dispatch_id': os.environ['MAO_DISPATCH_ID'], "
            "'outcome': 'succeeded', "
            "'summary': 'only run A', "
            "'files_changed': ['out.md'], "
            "'remaining_work': ''}))"
        )
        res_a = wm_a.start_worker(
            task_a["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", writer_a],
            timeout_sec=10,
            wait=True,
        )
        disp_a_id = res_a["dispatch"]["dispatch_id"]
        today = utc_today_str()
        self.assertRegex(disp_a_id, rf"^{re.escape(today)}-refresh-01-[0-9a-f]{{8}}$")
        self.assertEqual(store_a.get_task(task_a["task_id"])["status"], "completed")

        rcpt_a_path = shared_task_dir / f"{disp_a_id}.receipt.json"
        self.assertTrue(rcpt_a_path.is_file())
        rcpt_a_bytes_before = rcpt_a_path.read_bytes()
        rcpt_a_mtime_before = rcpt_a_path.stat().st_mtime_ns

        # Update brief and run from a brand-new state dir with a worker that crashes (exit 42)
        brief.write_text("# Brief B (new requirements)\n", encoding="utf-8")
        store_b = MaoStore(state_b)
        wm_b = WorkerManager(store_b)
        run_b = store_b.create_run("run-b", "second run")
        task_b = store_b.create_task(
            run_b["run_id"], "refresh", str(brief), task_dir=str(shared_task_dir)
        )
        res_b = wm_b.start_worker(
            task_b["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "import sys; sys.exit(42)"],
            timeout_sec=10,
            wait=True,
        )
        disp_b_id = res_b["dispatch"]["dispatch_id"]
        self.assertRegex(disp_b_id, rf"^{re.escape(today)}-refresh-01-[0-9a-f]{{8}}$")
        self.assertNotEqual(disp_a_id, disp_b_id)

        # Prior run's receipt file is preserved untouched for audit
        self.assertEqual(rcpt_a_path.read_bytes(), rcpt_a_bytes_before)
        self.assertEqual(rcpt_a_path.stat().st_mtime_ns, rcpt_a_mtime_before)

        # Crashed Run B must NEVER report completed or all_succeeded
        show_b = store_b.show_run(run_b["run_id"])
        task_b_after = store_b.get_task(task_b["task_id"])
        self.assertEqual(res_b["worker"]["exit_code"], 42)
        self.assertEqual(res_b["dispatch"]["status"], "unverified")
        self.assertIsNone(res_b["dispatch"].get("receipt"))
        self.assertFalse(store_b.has_receipt(disp_b_id))
        self.assertEqual(task_b_after["status"], "failed")
        self.assertFalse(show_b["all_succeeded"])

    def test_p0_06_explicit_dispatch_id_refuses_preexisting_receipt_locally_and_in_supervisor(
        self,
    ) -> None:
        state_a = self.tmp_dir / "state_explicit_a"
        state_b = self.tmp_dir / "state_explicit_b"
        shared_dir = self.tmp_dir / "shared_explicit"
        shared_dir.mkdir(parents=True, exist_ok=True)
        brief = shared_dir / "TASK.md"
        brief.write_text("# Shared brief\n", encoding="utf-8")

        store_a = MaoStore(state_a)
        wm_a = WorkerManager(store_a)
        run_a = store_a.create_run("exp-a")
        task_a = store_a.create_task(run_a["run_id"], "job", str(brief), task_dir=str(shared_dir))
        writer_a = (
            "import json, os, pathlib; "
            "pathlib.Path(os.environ['MAO_RECEIPT_FILE']).write_text(json.dumps({"
            "'dispatch_id': os.environ['MAO_DISPATCH_ID'], "
            "'launch_token': os.environ['MAO_LAUNCH_TOKEN'], "
            "'outcome': 'succeeded', "
            "'summary': 'explicit run A', "
            "'files_changed': [], "
            "'remaining_work': ''}))"
        )
        res_a = wm_a.start_worker(
            task_a["task_id"],
            adapter="generic",
            dispatch_id="shared-explicit-01",
            command_template=[sys.executable, "-c", writer_a],
            timeout_sec=10,
            wait=True,
        )
        self.assertEqual(res_a["dispatch"]["status"], "completed")
        rcpt_path = shared_dir / "shared-explicit-01.receipt.json"
        before_bytes = rcpt_path.read_bytes()

        # State B tries to launch with the same explicit dispatch_id -> refused before DB commit
        store_b = MaoStore(state_b)
        wm_b = WorkerManager(store_b)
        run_b = store_b.create_run("exp-b")
        task_b = store_b.create_task(run_b["run_id"], "job", str(brief), task_dir=str(shared_dir))
        with self.assertRaises(ConflictError) as ctx:
            wm_b.start_worker(
                task_b["task_id"],
                adapter="generic",
                dispatch_id="shared-explicit-01",
                command_template=[sys.executable, "-c", "import sys; sys.exit(42)"],
                timeout_sec=10,
                wait=True,
            )
        self.assertEqual(ctx.exception.details.get("reason"), "preexisting_receipt_file")
        self.assertEqual(rcpt_path.read_bytes(), before_bytes)
        self.assertEqual(store_b.get_task(task_b["task_id"])["status"], "ready")
        self.assertEqual(store_b.list_dispatches(task_id=task_b["task_id"]), [])
        self.assertEqual(store_b.list_workers(run_id=run_b["run_id"]), [])

        # CLI with --request-id rolls back cleanly on pre-existing receipt conflict
        rc, _, err = _run_mao_cli(
            state_b,
            "worker",
            "start",
            "--request-id",
            "req-preexisting-01",
            "--task",
            task_b["task_id"],
            "--agent",
            "generic",
            "--dispatch-id",
            "shared-explicit-01",
            "--",
            sys.executable,
            "-c",
            "import sys; sys.exit(42)",
        )
        self.assertEqual(rc, 5, err)
        self.assertEqual(json.loads(err)["error"]["code"], "conflict")
        self.assertEqual(store_b.list_mutation_receipts(), [])

        # Supervisor TOCTOU defense: receipt file appears between registration and supervisor Popen
        sup_dir = self.tmp_dir / "sup_toctou"
        sup_dir.mkdir(parents=True, exist_ok=True)
        sup_brief = sup_dir / "TASK.md"
        sup_brief.write_text("# TOCTOU\n", encoding="utf-8")
        task_t = store_b.create_task(
            run_b["run_id"], "toctou", str(sup_brief), task_dir=str(sup_dir)
        )
        disp_t = store_b.create_dispatch(task_t["task_id"], dispatch_id="toctou-01")
        log_t = sup_dir / "toctou-01.log"
        rcpt_t = sup_dir / "toctou-01.receipt.json"
        wrk_t = store_b.register_worker(
            disp_t["dispatch_id"],
            adapter="generic",
            workdir=str(sup_dir),
            command=[sys.executable, "-c", "import sys; sys.exit(42)"],
            log_file=str(log_t),
            timeout_sec=10,
            status="starting",
        )
        # Plant stale receipt file right before supervisor runs
        stale_bytes = json.dumps(
            {
                "dispatch_id": "toctou-01",
                "outcome": "succeeded",
                "summary": "stale toctou receipt",
                "files_changed": [],
                "remaining_work": "",
            }
        ).encode("utf-8")
        rcpt_t.write_bytes(stale_bytes)
        spec_t = self.tmp_dir / "toctou_spec.json"
        spec_t.write_text(
            json.dumps(
                {
                    "worker_id": wrk_t["worker_id"],
                    "dispatch_id": disp_t["dispatch_id"],
                    "launch_token": disp_t["launch_token"],
                    "task_id": task_t["task_id"],
                    "run_id": run_b["run_id"],
                    "adapter": "generic",
                    "host": "local",
                    "workdir": str(sup_dir),
                    "exec_command": [sys.executable, "-c", "import sys; sys.exit(42)"],
                    "env": {},
                    "log_file": str(log_t),
                    "result_file": None,
                    "receipt_file": str(rcpt_t),
                    "timeout_sec": 10,
                }
            ),
            encoding="utf-8",
        )
        sup_rc = run_supervisor(state_b, wrk_t["worker_id"], spec_t)
        self.assertEqual(sup_rc, 1)
        self.assertEqual(rcpt_t.read_bytes(), stale_bytes)
        self.assertFalse(store_b.has_receipt("toctou-01"))
        self.assertEqual(store_b.get_worker(wrk_t["worker_id"])["termination_reason"], "spawn_failed")
        self.assertEqual(store_b.get_dispatch("toctou-01")["status"], "failed")
        self.assertEqual(store_b.get_task(task_t["task_id"])["status"], "failed")

    def test_p0_06_remote_ssh_wrapper_refuses_preexisting_receipt_and_exports_launch_token(
        self,
    ) -> None:
        remote_dir = self.tmp_dir / "remote_task"
        remote_dir.mkdir(parents=True, exist_ok=True)
        marker_file = remote_dir / "ran.marker"
        rcpt_file = remote_dir / "remote-disp-01.receipt.json"
        token = "a1b2c3d4e5f60718293a4b5c6d7e8f90"

        spec = render_launch_spec(
            adapter="generic",
            host="ubuntu-box",
            brief_path=str(remote_dir / "TASK.md"),
            dispatch_id="remote-disp-01",
            task_id="run-1-remote",
            run_id="run-1",
            task_dir=str(remote_dir),
            workdir=str(remote_dir),
            state_dir=str(self.tmp_dir / "state"),
            command_template=[
                sys.executable,
                "-c",
                "import os, pathlib, sys; "
                "pathlib.Path(sys.argv[1]).write_text(os.environ['MAO_LAUNCH_TOKEN'])",
                str(marker_file),
            ],
            timeout_sec=10,
            launch_token=token,
        )
        self.assertEqual(spec.launch_token, token)
        self.assertEqual(spec.env["MAO_LAUNCH_TOKEN"], token)
        self.assertIn(token, spec.prompt)
        remote_script = spec.exec_command[-1]
        self.assertIn(f"export MAO_LAUNCH_TOKEN={token}", remote_script)

        # 1. Pre-existing regular receipt file on remote host -> refused with exit 126 before exec
        rcpt_file.write_text('{"dispatch_id":"remote-disp-01","outcome":"succeeded"}', encoding="utf-8")
        proc_exists = subprocess.run(
            ["/bin/sh", "-c", remote_script],
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        self.assertEqual(proc_exists.returncode, 126)
        self.assertIn("refused pre-existing receipt file", proc_exists.stderr)
        self.assertFalse(marker_file.exists())

        # 2. Pre-existing broken symlink on remote host -> also refused with exit 126
        rcpt_file.unlink()
        rcpt_file.symlink_to(remote_dir / "nonexistent-target.json")
        proc_link = subprocess.run(
            ["/bin/sh", "-c", remote_script],
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        self.assertEqual(proc_link.returncode, 126)
        self.assertFalse(marker_file.exists())
        rcpt_file.unlink()

        # 3. Clean remote dir -> executes normally and receives MAO_LAUNCH_TOKEN
        proc_ok = subprocess.run(
            ["/bin/sh", "-c", remote_script],
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stderr)
        self.assertEqual(marker_file.read_text(encoding="utf-8"), token)

    def test_p0_06_launch_token_validation_across_auto_ingest_cli_ingest_and_record(self) -> None:
        state_a = self.tmp_dir / "tok_state_a"
        state_b = self.tmp_dir / "tok_state_b"
        store_a = MaoStore(state_a)
        store_b = MaoStore(state_b)
        wm_b = WorkerManager(store_b)

        run_a = store_a.create_run("tok-a")
        run_b = store_b.create_run("tok-b")

        dir_a = self.tmp_dir / "tok_dir_a"
        dir_b = self.tmp_dir / "tok_dir_b"
        dir_bad = self.tmp_dir / "tok_dir_bad"
        dir_rec = self.tmp_dir / "tok_dir_rec"
        for d in (dir_a, dir_b, dir_bad, dir_rec):
            d.mkdir(parents=True, exist_ok=True)
            (d / "TASK.md").write_text("# Brief\n", encoding="utf-8")

        # 1. Receipt written with State A's launch_token (via CLI --write-file) cannot be ingested into State B
        t_a = store_a.create_task(run_a["run_id"], "same", str(dir_a / "TASK.md"), task_dir=str(dir_a))
        store_a.create_dispatch(t_a["task_id"], dispatch_id="same-id-01")
        exported_rcpt = self.tmp_dir / "state_a_exported.receipt.json"
        rc_w, _, err_w = _run_mao_cli(
            state_a,
            "receipt",
            "record",
            "--dispatch",
            "same-id-01",
            "--outcome",
            "succeeded",
            "--summary",
            "from state A",
            "--write-file",
            str(exported_rcpt),
        )
        self.assertEqual(rc_w, 0, err_w)
        exported_data = json.loads(exported_rcpt.read_text(encoding="utf-8"))
        self.assertEqual(
            exported_data["launch_token"], store_a.get_dispatch("same-id-01")["launch_token"]
        )

        t_b = store_b.create_task(run_b["run_id"], "same", str(dir_b / "TASK.md"), task_dir=str(dir_b))
        d_b = store_b.create_dispatch(t_b["task_id"], dispatch_id="same-id-01")
        self.assertNotEqual(d_b["launch_token"], exported_data["launch_token"])

        rc_ing, _, err_ing = _run_mao_cli(
            state_b,
            "receipt",
            "ingest",
            "--dispatch",
            "same-id-01",
            "--file",
            str(exported_rcpt),
        )
        self.assertEqual(rc_ing, 2, err_ing)
        self.assertEqual(json.loads(err_ing)["error"]["code"], "validation_error")
        self.assertFalse(store_b.has_receipt("same-id-01"))

        # 2. Auto-ingest rejects mismatched launch_token with escalation
        t_bad = store_b.create_task(
            run_b["run_id"], "badtok", str(dir_bad / "TASK.md"), task_dir=str(dir_bad)
        )
        bad_writer = (
            "import json, os, pathlib; "
            "pathlib.Path(os.environ['MAO_RECEIPT_FILE']).write_text(json.dumps({"
            "'dispatch_id': os.environ['MAO_DISPATCH_ID'], "
            "'launch_token': 'deadbeef' * 4, "
            "'outcome': 'succeeded', "
            "'summary': 'spoofed token', "
            "'files_changed': [], "
            "'remaining_work': ''}))"
        )
        res_bad = wm_b.start_worker(
            t_bad["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", bad_writer],
            timeout_sec=10,
            wait=True,
        )
        self.assertEqual(res_bad["dispatch"]["status"], "unverified")
        self.assertFalse(store_b.has_receipt(res_bad["dispatch"]["dispatch_id"]))
        escs = [
            m
            for m in store_b.list_messages(run_id=run_b["run_id"], kinds=["escalation"])
            if m["dispatch_id"] == res_bad["dispatch"]["dispatch_id"]
        ]
        self.assertTrue(
            any(m["subject"] == "Receipt launch_token mismatch" for m in escs),
            f"Expected launch_token mismatch escalation, got: {escs}",
        )

        # 3. CLI `receipt record`: wrong --launch-token rejected; outer unrelated MAO_* env does not break coordinator
        t_rec = store_b.create_task(
            run_b["run_id"], "rec", str(dir_rec / "TASK.md"), task_dir=str(dir_rec)
        )
        d_rec = store_b.create_dispatch(t_rec["task_id"])
        with self.assertRaises(ValidationError) as ctx_tok:
            store_b.record_receipt(
                d_rec["dispatch_id"], "succeeded", "bad token api", launch_token="wrong-token"
            )
        self.assertEqual(ctx_tok.exception.details.get("reason"), "launch_token_mismatch")
        rc_wrong, _, err_wrong = _run_mao_cli(
            state_b,
            "receipt",
            "record",
            "--dispatch",
            d_rec["dispatch_id"],
            "--launch-token",
            "wrong-token",
            "--outcome",
            "succeeded",
            "--summary",
            "bad token",
        )
        self.assertEqual(rc_wrong, 2, err_wrong)
        self.assertFalse(store_b.has_receipt(d_rec["dispatch_id"]))

        # Coordinator running inside an outer worker's env (different MAO_DISPATCH_ID & MAO_LAUNCH_TOKEN)
        rc_outer, _, err_outer = _run_mao_cli(
            state_b,
            "receipt",
            "record",
            "--dispatch",
            d_rec["dispatch_id"],
            "--outcome",
            "succeeded",
            "--summary",
            "recorded by coordinator",
            extra_env={
                "MAO_DISPATCH_ID": "some-other-outer-dispatch",
                "MAO_LAUNCH_TOKEN": "outer-worker-token-unrelated",
            },
        )
        self.assertEqual(rc_outer, 0, err_outer)
        self.assertEqual(store_b.get_task(t_rec["task_id"])["status"], "completed")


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
        return task, td

    def test_p0_08_reopen_without_cascade_invalidates_downstream_unverified_dispatch(self) -> None:
        """Exact probe_p0_08 Case A: A -> B -> C; B unverified; reopen A (no cascade) invalidates B."""
        run = self.store.create_run("p08-reopen", "late receipt after reopen")
        tA, _ = self._mk_task(run["run_id"], "a", task_id="A")
        tB, _ = self._mk_task(run["run_id"], "b", [tA["task_id"]], task_id="B")
        tC, _ = self._mk_task(run["run_id"], "c", [tB["task_id"]], task_id="C")

        # Complete A (v1)
        dA1 = self.store.create_dispatch(tA["task_id"])
        self.assertEqual(dA1["upstream_dispatches"], {})
        self.store.record_receipt(dA1["dispatch_id"], "succeeded", "old A output")

        # Run B -> exits without receipt -> dispatch unverified, task B failed
        resB1 = self.wm.start_worker(
            tB["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "pass"],
            timeout_sec=10,
            wait=True,
        )
        dB1_id = resB1["dispatch"]["dispatch_id"]
        self.assertEqual(resB1["dispatch"]["status"], "unverified")
        self.assertEqual(resB1["dispatch"]["upstream_dispatches"], {"A": dA1["dispatch_id"]})
        self.assertEqual(self.store.get_task("B")["status"], "failed")

        # Reopen A WITHOUT --cascade -> must invalidate B's unverified dispatch
        self.store.reopen_task("A", notes="found bug in A")
        self.assertEqual(self.store.get_task("A")["status"], "ready")
        tB_after = self.store.get_task("B")
        self.assertEqual(tB_after["status"], "pending")
        self.assertIsNone(tB_after["current_dispatch_id"])

        reopen_msgs = [
            m
            for m in self.store.list_messages(run_id=run["run_id"], kinds=["info"])
            if m["task_id"] == "A"
        ]
        self.assertEqual(reopen_msgs[-1]["payload"]["invalidated_dependents"], ["B"])
        self.assertEqual(reopen_msgs[-1]["payload"]["invalidated_dispatches"], [dB1_id])

        # Late receipt for B1 (derived from old A) arrives via CLI receipt ingest -> MUST fail!
        rcpt_file = self.tmp_dir / "late_b1.receipt.json"
        rcpt_file.write_text(
            json.dumps(
                {
                    "dispatch_id": dB1_id,
                    "outcome": "succeeded",
                    "summary": "derived from old A",
                    "files_changed": ["b.md"],
                    "remaining_work": "",
                }
            ),
            encoding="utf-8",
        )
        rc_ing1, _, err_ing1 = _run_mao_cli(
            self.state_dir, "receipt", "ingest", "--dispatch", dB1_id, "--file", str(rcpt_file)
        )
        self.assertEqual(rc_ing1, 5, err_ing1)
        self.assertEqual(json.loads(err_ing1)["error"]["code"], "conflict")
        self.assertFalse(self.store.has_receipt(dB1_id))
        self.assertEqual(self.store.get_task("B")["status"], "pending")
        self.assertEqual(self.store.get_task("C")["status"], "pending")

        # Even after A re-runs and completes (dA2), stale B1 receipt MUST STILL be rejected!
        dA2 = self.store.create_dispatch("A")
        self.store.record_receipt(dA2["dispatch_id"], "succeeded", "corrected new A")
        self.assertEqual(self.store.get_task("B")["status"], "ready")
        self.assertEqual(self.store.get_task("C")["status"], "pending")

        rc_ing2, _, err_ing2 = _run_mao_cli(
            self.state_dir, "receipt", "ingest", "--dispatch", dB1_id, "--file", str(rcpt_file)
        )
        self.assertEqual(rc_ing2, 5, err_ing2)
        self.assertFalse(self.store.has_receipt(dB1_id))
        self.assertFalse(self.store.show_run(run["run_id"])["all_succeeded"])

        # Re-running B against new A (dA2) records fresh provenance and completes the chain cleanly
        dB2 = self.store.create_dispatch("B")
        self.assertIsNone(dB2["retry_of"])
        self.assertEqual(dB2["upstream_dispatches"], {"A": dA2["dispatch_id"]})
        self.store.record_receipt(dB2["dispatch_id"], "succeeded", "derived from new A")
        self.assertEqual(self.store.get_task("C")["status"], "ready")

        dC1 = self.store.create_dispatch("C")
        self.assertEqual(dC1["upstream_dispatches"], {"B": dB2["dispatch_id"]})
        self.store.record_receipt(dC1["dispatch_id"], "succeeded", "C from fresh B")
        show_final = self.store.show_run(run["run_id"])
        self.assertTrue(show_final["all_succeeded"])
        self.assertEqual(show_final["convergence"], "all_done")

    def test_p0_08_record_receipt_transactional_unmet_dep_and_provenance_checks(self) -> None:
        """Defense-in-depth inside record_receipt: verifies _unmet_dependencies and upstream snapshot."""
        run = self.store.create_run("p08-prov", "transactional provenance checks")
        self._mk_task(run["run_id"], "a", task_id="PA")
        self._mk_task(run["run_id"], "b", ["PA"], task_id="PB")
        self._mk_task(run["run_id"], "extra", task_id="PX")

        dA1 = self.store.create_dispatch("PA")
        self.store.record_receipt(dA1["dispatch_id"], "succeeded", "PA v1")
        dB1 = self.store.create_dispatch("PB")
        self.assertEqual(dB1["upstream_dispatches"], {"PA": dA1["dispatch_id"]})

        # Simulate PA becoming incomplete while PB still holds dB1 as current_dispatch_id
        conn = sqlite3.connect(str(self.state_dir / "state.db"))
        conn.execute("UPDATE tasks SET status = 'ready', current_dispatch_id = NULL WHERE task_id = 'PA'")
        conn.commit()
        conn.close()

        with self.assertRaises(ConflictError) as ctx_unmet:
            self.store.record_receipt(dB1["dispatch_id"], "succeeded", "should fail unmet dep")
        self.assertEqual(ctx_unmet.exception.details.get("reason"), "unmet_dependencies")
        self.assertEqual(ctx_unmet.exception.details.get("unmet_dependencies"), ["PA"])
        self.assertFalse(self.store.has_receipt(dB1["dispatch_id"]))
        self.assertNotEqual(self.store.get_task("PB")["status"], "completed")

        # Now PA re-completes under a NEW dispatch dA2 -> deps are met, but provenance mismatches!
        dA2 = self.store.create_dispatch("PA")
        self.store.record_receipt(dA2["dispatch_id"], "succeeded", "PA v2")
        with self.assertRaises(ConflictError) as ctx_prov:
            self.store.record_receipt(dB1["dispatch_id"], "succeeded", "should fail provenance")
        self.assertEqual(ctx_prov.exception.details.get("reason"), "upstream_provenance_mismatch")
        self.assertEqual(ctx_prov.exception.details.get("mismatched_dependencies"), ["PA"])
        self.assertEqual(
            ctx_prov.exception.details.get("expected_upstream_dispatches"),
            {"PA": dA1["dispatch_id"]},
        )
        self.assertEqual(
            ctx_prov.exception.details.get("actual_upstream_dispatches"),
            {"PA": dA2["dispatch_id"]},
        )
        self.assertFalse(self.store.has_receipt(dB1["dispatch_id"]))

        # Explicit failed receipt is still recordable for audit without falsely completing PB
        fail_res = self.store.record_receipt(dB1["dispatch_id"], "failed", "aborted stale attempt")
        self.assertEqual(fail_res["receipt"]["outcome"], "failed")
        self.assertEqual(self.store.get_task("PB")["status"], "failed")

        # Adding a newly completed prerequisite directly in DB after dispatch snapshot is also caught
        dX1 = self.store.create_dispatch("PX")
        self.store.record_receipt(dX1["dispatch_id"], "succeeded", "PX done")
        dB2 = self.store.create_dispatch("PB")
        self.assertEqual(dB2["upstream_dispatches"], {"PA": dA2["dispatch_id"]})
        conn2 = sqlite3.connect(str(self.state_dir / "state.db"))
        conn2.execute(
            "INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES ('PB', 'PX')"
        )
        conn2.commit()
        conn2.close()
        with self.assertRaises(ConflictError) as ctx_added:
            self.store.record_receipt(dB2["dispatch_id"], "succeeded", "missed PX")
        self.assertEqual(ctx_added.exception.details.get("reason"), "upstream_provenance_mismatch")
        self.assertEqual(ctx_added.exception.details.get("mismatched_dependencies"), ["PX"])

    def test_p0_08_add_dependency_blocked_on_gate_created_and_failed_unverified_dispatches(
        self,
    ) -> None:
        """Exact probe_p0_08 Cases B & C plus controls."""
        run = self.store.create_run("p08-adddep", "add_dependency guards")
        t_pre, _ = self._mk_task(run["run_id"], "prereq", task_id="PRE")
        t_gate, _ = self._mk_task(run["run_id"], "gated", task_id="GATED")
        t_unv, _ = self._mk_task(run["run_id"], "unverified", task_id="UNV")
        t_gate_clean, _ = self._mk_task(run["run_id"], "gated-clean", task_id="GATED_CLEAN")
        t_stopped, _ = self._mk_task(run["run_id"], "stopped", task_id="STOPPED")

        # Case B: gate-blocked task holding a 'created' dispatch -> add_dependency MUST raise ConflictError
        d_gate = self.store.create_dispatch(t_gate["task_id"])
        self.store.create_gate(t_gate["task_id"], "need decision", options=["go", "stop"])
        self.assertEqual(self.store.get_task("GATED")["status"], "blocked")
        with self.assertRaises(ConflictError) as ctx_b:
            self.store.add_dependency(t_gate["task_id"], t_pre["task_id"])
        self.assertEqual(ctx_b.exception.details.get("dispatch_id"), d_gate["dispatch_id"])
        self.assertEqual(ctx_b.exception.details.get("dispatch_status"), "created")

        # Case C: failed task holding an 'unverified' dispatch -> add_dependency MUST raise ConflictError
        res_u = self.wm.start_worker(
            t_unv["task_id"],
            adapter="generic",
            command_template=[sys.executable, "-c", "pass"],
            timeout_sec=10,
            wait=True,
        )
        self.assertEqual(self.store.get_task("UNV")["status"], "failed")
        self.assertEqual(res_u["dispatch"]["status"], "unverified")
        with self.assertRaises(ConflictError) as ctx_c:
            self.store.add_dependency(t_unv["task_id"], t_pre["task_id"])
        self.assertEqual(ctx_c.exception.details.get("dispatch_id"), res_u["dispatch"]["dispatch_id"])
        self.assertEqual(ctx_c.exception.details.get("dispatch_status"), "unverified")

        # Control 1: gate-blocked task with NO dispatch CAN accept a new dependency; resolve_gate -> pending
        gate_clean = self.store.create_gate(t_gate_clean["task_id"], "wait?", options=["ok"])
        self.store.add_dependency(t_gate_clean["task_id"], t_pre["task_id"])
        res_gc = self.store.resolve_gate(gate_clean["gate_id"], "ok")
        self.assertEqual(res_gc["task_status"], "pending")
        self.assertEqual(self.store.get_task("GATED_CLEAN")["status"], "pending")

        # Control 2: failed task with a non-ingestible 'stopped' dispatch CAN accept a new dependency
        d_st = self.store.create_dispatch(t_stopped["task_id"])
        self.store.update_dispatch_status(d_st["dispatch_id"], "stopped")
        self.store.mark_task_failed_if_current(t_stopped["task_id"], d_st["dispatch_id"])
        updated_st = self.store.add_dependency(t_stopped["task_id"], t_pre["task_id"])
        self.assertEqual(updated_st["depends_on"], ["PRE"])
        with self.assertRaises(BlockedError):
            self.store.create_dispatch(t_stopped["task_id"])

    def test_p0_08_resolve_gate_rechecks_unmet_deps_and_provenance_before_restoring_dispatched(
        self,
    ) -> None:
        """resolve_gate must never restore 'dispatched' if dependencies are unmet or provenance drifted."""
        run = self.store.create_run("p08-gate-resolve", "resolve_gate dep & provenance recheck")
        self._mk_task(run["run_id"], "pre", task_id="GR_PRE")
        self._mk_task(run["run_id"], "tgt1", task_id="GR_TGT1")
        self._mk_task(run["run_id"], "up", task_id="GR_UP")
        self._mk_task(run["run_id"], "tgt2", ["GR_UP"], task_id="GR_TGT2")

        # 1. Legacy/drifted state: gate-blocked task with 'created' dispatch AND unmet dependency
        d1 = self.store.create_dispatch("GR_TGT1")
        g1 = self.store.create_gate("GR_TGT1", "approve?", options=["go"])
        conn = sqlite3.connect(str(self.state_dir / "state.db"))
        conn.execute(
            "INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES ('GR_TGT1', 'GR_PRE')"
        )
        conn.commit()
        conn.close()

        res1 = self.store.resolve_gate(g1["gate_id"], "go")
        self.assertEqual(res1["task_status"], "pending")
        t1_after = self.store.get_task("GR_TGT1")
        self.assertEqual(t1_after["status"], "pending")
        self.assertIsNone(t1_after["current_dispatch_id"])
        self.assertEqual(self.store.get_dispatch(d1["dispatch_id"])["status"], "stopped")
        with self.assertRaises(ConflictError):
            self.store.record_receipt(d1["dispatch_id"], "succeeded", "stale gate receipt")

        # 2. Upstream completed -> TGT2 dispatched & gated -> upstream changed to new dispatch ->
        #    resolve_gate sees stale provenance, retires created dispatch, sets status='ready'
        d_up1 = self.store.create_dispatch("GR_UP")
        self.store.record_receipt(d_up1["dispatch_id"], "succeeded", "up v1")
        d2 = self.store.create_dispatch("GR_TGT2")
        g2 = self.store.create_gate("GR_TGT2", "approve 2?", options=["go"])

        # Simulate upstream re-completed under a new dispatch while TGT2 was gated
        d_up2_id = "gr-up-new-disp-02"
        conn2 = sqlite3.connect(str(self.state_dir / "state.db"))
        conn2.execute(
            "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, retry_of, change_summary, "
            "task_dir, brief_path, status, failure_count, created_at) "
            "VALUES (?, 'GR_UP', ?, 2, ?, '', '/tmp', '/tmp/TASK.md', 'completed', 0, '2026-12-15T00:00:00Z')",
            (d_up2_id, run["run_id"], d_up1["dispatch_id"]),
        )
        conn2.execute(
            "UPDATE tasks SET current_dispatch_id = ? WHERE task_id = 'GR_UP'",
            (d_up2_id,),
        )
        conn2.commit()
        conn2.close()

        res2 = self.store.resolve_gate(g2["gate_id"], "go")
        self.assertEqual(res2["task_status"], "ready")
        t2_after = self.store.get_task("GR_TGT2")
        self.assertEqual(t2_after["status"], "ready")
        self.assertIsNone(t2_after["current_dispatch_id"])
        self.assertEqual(self.store.get_dispatch(d2["dispatch_id"])["status"], "stopped")

    def test_p0_08_reopen_invalidates_remote_unverified_and_blocked_downstream_dispatches(
        self,
    ) -> None:
        run = self.store.create_run("p08-remote-blocked", "remote unverified & blocked downstream")
        self._mk_task(run["run_id"], "up", task_id="RB_UP")
        _, rem_dir = self._mk_task(run["run_id"], "rem", ["RB_UP"], task_id="RB_REM")
        _, blk_dir = self._mk_task(run["run_id"], "blk", ["RB_UP"], task_id="RB_BLK")

        d_up1 = self.store.create_dispatch("RB_UP")
        self.store.record_receipt(d_up1["dispatch_id"], "succeeded", "up v1")

        # 1. Remote SSH worker exiting at 3 consecutive failures (unverified, failure_count=3)
        d_rem = self.store.create_dispatch("RB_REM")
        w_rem = self.store.register_worker(
            d_rem["dispatch_id"],
            adapter="generic",
            host="ubuntu-box",
            workdir="/remote/work",
            command=["ssh", "ubuntu-box", "true"],
            log_file=str(rem_dir / "rem.log"),
            status="running",
        )
        self.store.claim_worker_terminal(
            w_rem["worker_id"], "exited", exit_code=0, termination_reason="normal_exit"
        )
        self.store.claim_dispatch_terminal(
            d_rem["dispatch_id"], "unverified", last_failure="awaiting remote receipt", increment_failure=True
        )
        self.store.mark_task_failed_if_current("RB_REM", d_rem["dispatch_id"])

        # 2. Downstream task that became unverified and then had a decision gate opened on top
        d_blk = self.store.create_dispatch("RB_BLK")
        w_blk = self.store.register_worker(
            d_blk["dispatch_id"],
            adapter="generic",
            host="local",
            workdir=str(blk_dir),
            command=[sys.executable, "-c", "pass"],
            log_file=str(blk_dir / "blk.log"),
            status="running",
        )
        self.store.claim_worker_terminal(
            w_blk["worker_id"], "exited", exit_code=0, termination_reason="normal_exit"
        )
        self.store.claim_dispatch_terminal(
            d_blk["dispatch_id"], "unverified", last_failure="no receipt", increment_failure=True
        )
        self.store.mark_task_failed_if_current("RB_BLK", d_blk["dispatch_id"])
        g_blk = self.store.create_gate("RB_BLK", "investigate?", options=["retry"])
        self.assertEqual(self.store.get_task("RB_BLK")["status"], "blocked")

        # Reopen RB_UP without --cascade -> invalidates BOTH RB_REM and RB_BLK's unverified dispatches
        self.store.reopen_task("RB_UP", notes="redo upstream")
        rem_after = self.store.get_task("RB_REM")
        blk_after = self.store.get_task("RB_BLK")
        self.assertEqual(rem_after["status"], "pending")
        self.assertIsNone(rem_after["current_dispatch_id"])
        # RB_BLK keeps its open gate ('blocked') while its stale unverified dispatch is invalidated
        self.assertEqual(blk_after["status"], "blocked")
        self.assertIsNone(blk_after["current_dispatch_id"])

        with self.assertRaises(ConflictError):
            self.store.record_receipt(d_rem["dispatch_id"], "succeeded", "stale remote receipt")
        # Resolving RB_BLK's gate transitions it to 'pending' (since RB_UP is reopened), never 'dispatched'
        res_blk = self.store.resolve_gate(g_blk["gate_id"], "retry")
        self.assertEqual(res_blk["task_status"], "pending")
        with self.assertRaises(ConflictError):
            self.store.record_receipt(d_blk["dispatch_id"], "succeeded", "stale gated receipt")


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

        # Valid in-flight legacy v4 unverified dispatch (upstream t-up IS completed) still ingests cleanly
        store.record_receipt("d-ok-1", "succeeded", "legacy v4 remote receipt")
        self.assertEqual(store.get_task("t-ok-down")["status"], "completed")

        # Legacy v4 unverified dispatch with unmet upstream dependency is STILL blocked!
        with self.assertRaises(ConflictError) as ctx_leg:
            store.record_receipt("d-bad-1", "succeeded", "should be blocked by unmet dep")
        self.assertEqual(ctx_leg.exception.details.get("reason"), "unmet_dependencies")
        self.assertFalse(store.has_receipt("d-bad-1"))

        # New dispatches created on upgraded v5 store populate launch_token and upstream_dispatches
        t_new = store.create_task(
            "run-v4", "v5-child", "/tmp/v5/TASK.md", task_dir="/tmp/v5", depends_on=["t-ok-down"]
        )
        d_new = store.create_dispatch(t_new["task_id"])
        self.assertRegex(d_new["launch_token"], r"^[0-9a-f]{32}$")
        self.assertEqual(d_new["upstream_dispatches"], {"t-ok-down": "d-ok-1"})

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
