from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from mao import task_profiles
from mao.adapters import build_worker_prompt, render_launch_spec
from mao.contracts import create_contract, verify_contract
from mao.db import MaoStore
from mao.errors import ConflictError, SafetyError, ValidationError
from mao.worker import WorkerManager


MAO = Path(__file__).resolve().parents[1] / "bin" / "mao"


def _write_fake_agent(path: Path, script_body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{script_body}\n", encoding="utf-8")
    path.chmod(0o700)
    return path


class QuickDispatchAndProtocolTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="mao-quick-test-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.state_dir = self.root / "state"
        self.store = MaoStore(self.state_dir)
        self.wm = WorkerManager(self.store)
        self.addCleanup(self._stop_workers)

    def _stop_workers(self) -> None:
        for w in self.store.list_workers():
            if w["status"] in ("starting", "running", "stalled") or w.get("termination_pending"):
                self.wm.stop_worker(w["worker_id"], reason="test cleanup")

    def _cli(self, *args: str, env_extra: dict[str, str] | None = None, expect_rc: int | None = 0) -> dict:
        env = os.environ.copy()
        for key in ("MAO_DISPATCH_ID", "MAO_LAUNCH_TOKEN", "MAO_TASK_ID", "MAO_RUN_ID"):
            env.pop(key, None)
        if env_extra:
            env.update(env_extra)
        proc = subprocess.run(
            [str(MAO), "--state-dir", str(self.state_dir), *args, "--json"],
            capture_output=True,
            text=True,
            env=env,
            cwd=str(self.root),
        )
        if expect_rc is not None:
            self.assertEqual(proc.returncode, expect_rc, f"stdout={proc.stdout}\nstderr={proc.stderr}")
        payload = proc.stdout if proc.returncode == 0 else (proc.stderr or proc.stdout)
        return json.loads(payload)

    def _prepare_task(self, slug: str = "demo", *, spec_overrides: dict | None = None) -> tuple[str, Path, Path]:
        task_dir = self.root / slug
        task_dir.mkdir(parents=True, exist_ok=True)
        brief = task_dir / "TASK.md"
        brief.write_text("Write sorted result.\n", encoding="utf-8")
        result_file = task_dir / "result.md"
        run = self.store.create_run(name=f"run-{slug}")
        task = self.store.create_task(
            run["run_id"], slug, str(brief), task_dir=str(task_dir), result_file=str(result_file),
        )
        ws_id = f"ws-{slug}"
        spec = task_profiles.render_profile("report", ws_id)
        if spec_overrides:
            spec.update(spec_overrides)
        self.store.set_task_spec(task["task_id"], spec)
        self.store.register_workspace(ws_id, "task_dir", str(task_dir))
        return task["task_id"], task_dir, result_file

    def test_version_and_fast_path_capabilities(self) -> None:
        info = self._cli("--version")
        self.assertEqual(info["version"], "0.6.0")
        self.assertIn("quick-dispatch-v1", info["capabilities"])
        self.assertIn("workflow-solo-v1", info["capabilities"])

    def test_prompt_trimming_and_modes(self) -> None:
        task_dir = self.root / "prompt-check"
        task_dir.mkdir()
        brief = task_dir / "TASK.md"
        brief.write_text("hello", encoding="utf-8")
        result = str(task_dir / "result.md")

        std_no_fx = build_worker_prompt(
            str(brief), "2026-12-27-demo-01", task_id="t1", task_dir=str(task_dir),
            result_file=result, include_effects=False,
        )
        self.assertNotIn("mao effect event", std_no_fx)
        self.assertIn("Skeleton-first", std_no_fx)

        combined = build_worker_prompt(
            str(brief), "2026-12-27-demo-01", task_id="t1", task_dir=str(task_dir),
            result_file=result, include_effects=False, protocol_mode="combined",
        )
        self.assertIn("single combined token-bound receipt and outcome declaration", combined)
        self.assertNotIn("mao effect event", combined)
        examples = [json.loads(line.strip()) for line in combined.splitlines() if line.strip().startswith('{"dispatch_id"')]
        self.assertEqual(len(examples), 1)
        self.assertIn("completion", examples[0])
        self.assertIn("declaration", examples[0])

        minimal = build_worker_prompt(
            str(brief), "2026-12-27-demo-01", task_id="t1", task_dir=str(task_dir),
            result_file=result, include_effects=False, protocol_mode="minimal",
        )
        self.assertNotIn("Skeleton-first", minimal)
        self.assertNotIn("mao effect event", minimal)
        self.assertNotIn("launch_token", minimal)
        self.assertIn("No separate receipt or outcome JSON file is required", minimal)
        self.assertLess(len(minimal), len(std_no_fx))

    def test_standard_launch_spec_hash_omits_default_protocol_mode(self) -> None:
        task_dir = self.root / "hash-check"
        task_dir.mkdir()
        brief = task_dir / "TASK.md"
        brief.write_text("hi", encoding="utf-8")
        spec = render_launch_spec(
            adapter="claude", brief_path=str(brief), dispatch_id="2026-12-27-hash-01",
            task_id="t1", run_id="r1", task_dir=str(task_dir), workdir=str(task_dir),
            state_dir=str(self.state_dir), result_file=str(task_dir / "result.md"),
            protocol_mode="standard",
        )
        self.assertNotIn("protocol_mode", spec.to_dict())

    def test_option_a_combined_receipt_declaration_and_shorthand_items(self) -> None:
        for mode in ("declaration", "items"):
            with self.subTest(mode=mode):
                task_id, _, result_file = self._prepare_task(slug=f"comb-{mode}")
                payload_extra = (
                    '"declaration": {"summary": "done", "items": [{"id": "report", "ref": "result.md"}]}'
                    if mode == "declaration"
                    else '"items": [{"id": "report", "ref": "result.md"}]'
                )
                agent = _write_fake_agent(
                    self.root / f"agent-{mode}.py",
                    f"""
import json, os
from pathlib import Path
Path(os.environ["MAO_RESULT_FILE"]).write_text("2, 5, 9; sum=16\\n", encoding="utf-8")
Path(os.environ["MAO_RECEIPT_FILE"]).write_text(
    '{{"dispatch_id": "' + os.environ["MAO_DISPATCH_ID"] + '", '
    '"launch_token": "' + os.environ["MAO_LAUNCH_TOKEN"] + '", '
    '"outcome": "succeeded", "summary": "done", "files_changed": ["result.md"], '
    '"remaining_work": "", "completion": "complete", '
    + {payload_extra!r} + '}}',
    encoding="utf-8",
)
""",
                )
                started = self.wm.start_worker(
                    task_id, adapter="claude", binary=str(agent),
                    protocol_mode="combined", timeout_sec=10, wait=True,
                )
                dispatch_id = started["dispatch"]["dispatch_id"]
                self.assertEqual(started["worker"]["status"], "exited")
                self.assertTrue(self.store.has_receipt(dispatch_id))
                self.assertFalse((result_file.parent / f"{dispatch_id}.outcome.json").exists())

                declared = self.store.ingest_outcome(dispatch_id)
                self.assertEqual(declared["completion"], "complete")
                self.store.collect_outcome(dispatch_id)
                subject = self.store.get_outcome(dispatch_id)["subject_digest"]
                self.store.review_outcome(dispatch_id, "review", subject, "coord", "pass", notes="checked")
                seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
                finished = self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="checked")
                self.assertEqual(finished["decision"], "accepted")

    def test_worker_following_prompt_template_ingests_for_combined_and_standard(self) -> None:
        for protocol_mode in ("combined", "standard"):
            with self.subTest(protocol_mode=protocol_mode):
                task_id, task_dir, _ = self._prepare_task(slug=f"tpl-{protocol_mode}")
                agent = _write_fake_agent(
                    self.root / f"agent-tpl-{protocol_mode}.py",
                    """
import json, os, sys
from pathlib import Path

prompt = sys.argv[-1]
examples = [
    json.loads(line.strip())
    for line in prompt.splitlines()
    if line.strip().startswith('{"dispatch_id"')
]
Path(os.environ["MAO_RESULT_FILE"]).write_text("report body\\n", encoding="utf-8")
token = os.environ["MAO_LAUNCH_TOKEN"]
if len(examples) == 1:
    combined = examples[0]
    combined["launch_token"] = token
    combined["summary"] = "Delivered report"
    combined["declaration"]["summary"] = "Delivered report"
    Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps(combined), encoding="utf-8")
else:
    receipt, envelope = examples
    receipt["launch_token"] = token
    receipt["summary"] = "Delivered report"
    envelope["launch_token"] = token
    envelope["declaration"]["summary"] = "Delivered report"
    Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps(receipt), encoding="utf-8")
    outcome_path = Path(os.environ["MAO_TASK_DIR"]) / f"{os.environ['MAO_DISPATCH_ID']}.outcome.json"
    outcome_path.write_text(json.dumps(envelope), encoding="utf-8")
""",
                )
                started = self.wm.start_worker(
                    task_id, adapter="claude", binary=str(agent),
                    protocol_mode=protocol_mode, timeout_sec=10, wait=True,
                )
                dispatch_id = started["dispatch"]["dispatch_id"]
                prompt = started["launch_spec"]["prompt"]
                self.assertIn("- Required Outcomes: report (file_set)", prompt)
                self.assertNotIn('"id": "deliverable"', prompt)
                self.assertEqual(started["worker"]["status"], "exited")

                declared = self.store.ingest_outcome(dispatch_id)
                self.assertEqual(declared["completion"], "complete")
                self.assertEqual(declared["declared"]["items"], [{"id": "report", "ref": "result.md"}])

                collected = self.store.collect_outcome(dispatch_id)
                self.assertEqual(collected["state"], "observed")
                subject = self.store.get_outcome(dispatch_id)["subject_digest"]
                self.store.review_outcome(dispatch_id, "review", subject, "coord", "pass", notes="checked")
                seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
                finished = self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="checked")
                self.assertEqual(finished["decision"], "accepted")

    def test_option_b_minimal_single_file_report_end_to_end(self) -> None:
        task_id, _, result_file = self._prepare_task(slug="min-ok")
        agent = _write_fake_agent(
            self.root / "agent-min.py",
            """
import os
from pathlib import Path
Path(os.environ["MAO_RESULT_FILE"]).write_text("2, 5, 9; sum=16\\n", encoding="utf-8")
""",
        )
        started = self.wm.start_worker(
            task_id, adapter="claude", binary=str(agent),
            protocol_mode="minimal", timeout_sec=10, wait=True,
        )
        dispatch_id = started["dispatch"]["dispatch_id"]
        self.assertEqual(started["launch_spec"]["protocol_mode"], "minimal")
        self.assertFalse(self.store.has_receipt(dispatch_id))
        self.assertFalse((result_file.parent / f"{dispatch_id}.outcome.json").exists())

        declared = self.store.ingest_outcome(dispatch_id)
        self.assertEqual(declared["completion"], "complete")
        self.assertEqual(declared["declared"]["items"], [{"id": "report", "ref": "result.md"}])
        self.store.collect_outcome(dispatch_id)
        subject = self.store.get_outcome(dispatch_id)["subject_digest"]
        self.store.review_outcome(dispatch_id, "review", subject, "coord", "pass", notes="verified")
        seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
        finished = self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="verified")
        self.assertEqual(finished["decision"], "accepted")

    def test_option_b_hard_safety_gates(self) -> None:
        # Non-low risk refused
        t_med, _, _ = self._prepare_task(slug="min-risk", spec_overrides={"risk": "medium"})
        agent = _write_fake_agent(self.root / "noop-agent.py", "import os; from pathlib import Path; Path(os.environ['MAO_RESULT_FILE']).write_text('ok')")
        with self.assertRaises(SafetyError):
            self.wm.start_worker(t_med, adapter="claude", binary=str(agent), protocol_mode="minimal")

        # Effects refused
        t_fx, _, _ = self._prepare_task(
            slug="min-fx",
            spec_overrides={"effects": [{"id": "fx", "kind": "mock", "target": "t", "action": "w", "risk": "low"}]},
        )
        with self.assertRaises(SafetyError):
            self.wm.start_worker(t_fx, adapter="claude", binary=str(agent), protocol_mode="minimal")

        # Interactive tools refused
        t_int, _, _ = self._prepare_task(slug="min-int")
        with self.assertRaises(SafetyError):
            self.wm.start_worker(
                t_int, adapter="claude", binary=str(agent),
                allow_interactive_tools=True, protocol_mode="minimal",
            )

        # allow_no_op refused
        t_noop, _, _ = self._prepare_task(slug="min-noop", spec_overrides={"allow_no_op": True})
        with self.assertRaises(ValidationError):
            self.wm.start_worker(t_noop, adapter="claude", binary=str(agent), protocol_mode="minimal")

        # Empty result file rejected on ingest
        t_empty, _, _ = self._prepare_task(slug="min-empty")
        empty_agent = _write_fake_agent(
            self.root / "empty-agent.py",
            "import os; from pathlib import Path; Path(os.environ['MAO_RESULT_FILE']).write_text('')",
        )
        started = self.wm.start_worker(
            t_empty, adapter="claude", binary=str(empty_agent), protocol_mode="minimal", wait=True,
        )
        with self.assertRaisesRegex(ValidationError, "empty"):
            self.store.ingest_outcome(started["dispatch"]["dispatch_id"])

        # Non-zero exit rejected on ingest
        t_fail, _, _ = self._prepare_task(slug="min-fail")
        fail_agent = _write_fake_agent(
            self.root / "fail-agent.py",
            "import os, sys; from pathlib import Path; Path(os.environ['MAO_RESULT_FILE']).write_text('partial'); sys.exit(2)",
        )
        started_fail = self.wm.start_worker(
            t_fail, adapter="claude", binary=str(fail_agent), protocol_mode="minimal", wait=True,
        )
        with self.assertRaises(ConflictError):
            self.store.ingest_outcome(started_fail["dispatch"]["dispatch_id"])

    def test_cli_quick_and_accept_two_step_with_idempotency_and_self_sign_block(self) -> None:
        agent = _write_fake_agent(
            self.root / "quick-agent.py",
            "import os\nfrom pathlib import Path\nPath(os.environ['MAO_RESULT_FILE']).write_text('2, 5, 9; sum=16\\n', encoding='utf-8')\n",
        )
        dry = self._cli(
            "dispatch", "quick", "--agent", "claude", "--binary", str(agent),
            "--prompt", "Sort 9, 2, 5 and sum them.", "--dry-run",
        )
        self.assertTrue(dry["dry_run"])
        self.assertEqual(dry["protocol_mode"], "minimal")
        self.assertEqual(self.store.list_runs(), [])

        dry_combined = self._cli(
            "dispatch", "quick", "--agent", "claude", "--binary", str(agent),
            "--prompt", "Sort 9, 2, 5 and sum them.", "--protocol", "combined", "--dry-run",
        )
        self.assertIn('"id": "report"', dry_combined["launch_spec"]["prompt"])
        self.assertNotIn('"id": "deliverable"', dry_combined["launch_spec"]["prompt"])

        launched = self._cli(
            "dispatch", "quick", "--agent", "claude", "--binary", str(agent),
            "--prompt", "Sort 9, 2, 5 and sum them.", "--slug", "sort-sum",
            "--request-id", "quick-01", "--timeout", "10", "--wait",
        )
        dispatch_id = launched["dispatch_id"]
        self.assertEqual(launched["protocol_mode"], "minimal")
        self.assertEqual(launched["outcome"]["completion"], "complete")
        self.assertEqual(launched["outcome"]["state"], "observed")
        self.assertTrue(Path(launched["result_file"]).read_text(encoding="utf-8").startswith("2, 5, 9"))

        # Idempotent replay returns cached response without creating another run
        replayed = self._cli(
            "dispatch", "quick", "--agent", "claude", "--binary", str(agent),
            "--prompt", "Sort 9, 2, 5 and sum them.", "--slug", "sort-sum",
            "--request-id", "quick-01", "--timeout", "10", "--wait",
        )
        self.assertTrue(replayed["replayed"])
        self.assertEqual(replayed["dispatch_id"], dispatch_id)
        self.assertEqual(len(self.store.list_runs()), 1)

        # Worker env cannot self-accept
        self._cli(
            "dispatch", "accept", dispatch_id, "--notes", "self approve",
            env_extra={"MAO_DISPATCH_ID": dispatch_id, "MAO_LAUNCH_TOKEN": "tok"},
            expect_rc=7,
        )

        # Independent coordinator accepts in one step and completes single-task run
        accepted = self._cli(
            "dispatch", "accept", dispatch_id, "--reviewer", "coord",
            "--notes", "Read result.md and verified 2, 5, 9 sum=16",
        )
        self.assertEqual(accepted["decision"], "accepted")
        self.assertTrue(accepted["run_completed"])
        self.assertEqual(self.store.get_dispatch(dispatch_id)["status"], "completed")

    def test_cli_accept_with_contract_bridge_and_drift_rejection(self) -> None:
        agent = _write_fake_agent(
            self.root / "contract-agent.py",
            "import os\nfrom pathlib import Path\nPath(os.environ['MAO_RESULT_FILE']).write_text('OK\\n', encoding='utf-8')\n",
        )
        launched = self._cli(
            "dispatch", "quick", "--agent", "claude", "--binary", str(agent),
            "--prompt", "Write OK to result.md", "--slug", "with-contract",
            "--timeout", "10", "--wait",
        )
        task_id = launched["task_id"]
        dispatch_id = launched["dispatch_id"]
        task_dir = Path(launched["task_dir"])

        # Prepare a protected check script that passes now that result.md says OK
        checker = task_dir / "check.py"
        checker.write_text(
            "from pathlib import Path\nassert Path('result.md').read_text(encoding='utf-8').strip() == 'OK'\n",
            encoding="utf-8",
        )
        # To avoid vacuous baseline, create the contract with a separate root before editing or test drift cleanly
        spec = {
            "risk": "low",
            "allow_review_debt": False,
            "protected_paths": ["check.py"],
            "checks": [{"argv": [sys.executable, "check.py"], "cwd": ".", "expected_exit": 0, "timeout_sec": 10}],
        }
        contract_dir = self.root / "contract-check"
        contract_dir.mkdir()
        (contract_dir / "check.py").write_text(
            "from pathlib import Path\nassert Path('marker.txt').read_text(encoding='utf-8').strip() == 'done'\n",
            encoding="utf-8",
        )
        create_contract(self.store, str(contract_dir), spec, task_id=task_id, contract_id="c-1")
        (contract_dir / "marker.txt").write_text("done\n", encoding="utf-8")
        verified = verify_contract(self.store, "c-1", dispatch_id=dispatch_id)
        self.assertEqual(verified["verdict"], "verified")

        # Drift causes accept --contract to refuse
        (contract_dir / "marker.txt").write_text("tampered\n", encoding="utf-8")
        err = self._cli(
            "dispatch", "accept", dispatch_id, "--contract", "c-1",
            "--notes", "Should fail on drift", expect_rc=5,
        )
        self.assertEqual(err["error"]["code"], "conflict")

        # Restoring matching content and re-verifying allows accept --contract
        (contract_dir / "marker.txt").write_text("done\n", encoding="utf-8")
        self.assertEqual(verify_contract(self.store, "c-1", dispatch_id=dispatch_id)["verdict"], "verified")
        accepted = self._cli(
            "dispatch", "accept", dispatch_id, "--contract", "c-1",
            "--notes", "Accepted via verified contract",
        )
        self.assertEqual(accepted["decision"], "accepted")
        self.assertEqual(accepted["contract"]["contract_id"], "c-1")
        self.assertEqual(accepted["contract"]["verdict"], "verified")


if __name__ == "__main__":
    unittest.main()
