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


if __name__ == "__main__":
    unittest.main()
