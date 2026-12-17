"""Codex argv, launch ownership, and supervised dispatch regression tests."""

from contextlib import redirect_stderr, redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from mao.adapters import describe_adapter, render_launch_spec
from mao.cli import main
from mao.db import MaoStore
from mao.errors import SafetyError, ValidationError
from mao.outcome import digest
from mao.worker import WorkerManager


FAKE_CODEX = r"""
import json, os, sys
from pathlib import Path

argv = sys.argv[1:]
task_dir = Path(os.environ["MAO_TASK_DIR"])
(task_dir / "argv.json").write_text(json.dumps(argv))
Path(argv[argv.index("-o") + 1]).write_text("Codex final message\n")
print(json.dumps({"type": "turn.completed"}))
if "one" in task_dir.parts:
    result = Path(os.environ["MAO_RESULT_FILE"])
    result.write_text("# One-v1 report\n")
    receipt = dict(
        dispatch_id=os.environ["MAO_DISPATCH_ID"],
        launch_token=os.environ["MAO_LAUNCH_TOKEN"],
        outcome="succeeded", summary="Report written",
        files_changed=[str(result)], remaining_work="",
    )
    Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps(receipt))
"""


class CodexAdapterTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for key in ("MAO_DISPATCH_ID", "MAO_LAUNCH_TOKEN", "MAO_TASK_ID"):
            os.environ.pop(key, None)
        folder = tempfile.TemporaryDirectory(prefix="mao-codex-")
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.state = self.root / "state"
        self.task_dir = self.root / "task with space"
        self.task_dir.mkdir()
        self.brief = self.task_dir / "TASK.md"
        self.brief.write_text("Task brief\n")
        self.result = self.task_dir / "result.md"
        self.result.write_text("# Report\n\nCollected evidence.\n")
        self.binary = self.root / "fake codex"
        self.binary.write_text(f"#!{sys.executable}\n" + FAKE_CODEX)
        self.binary.chmod(0o700)
        self.store = MaoStore(self.state)
        self.store.create_run("Codex", run_id="run")
        self.store.create_task(
            "run", "task", str(self.brief), task_id="task",
            task_dir=str(self.task_dir), result_file=str(self.result),
        )
        self.manager = WorkerManager(self.store)
        self.render_args = {
            "brief_path": str(self.brief), "task_dir": str(self.task_dir),
            "workdir": str(self.task_dir), "state_dir": str(self.state),
            "task_id": "task", "run_id": "run", "dispatch_id": "test",
            "result_file": str(self.result),
        }

    def cli(self, *args, code=0):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            actual = main(["--state-dir", str(self.state), *args, "--json"])
        self.assertEqual(actual, code, stderr.getvalue() + stdout.getvalue())
        return json.loads(stdout.getvalue() if code == 0 else stderr.getvalue())

    def test_worker_start_uses_isolated_output_and_preserves_report_hash(self):
        before = hashlib.sha256(self.result.read_bytes()).hexdigest()
        started = self.cli(
            "worker", "start", "--task", "task", "--agent", "codex", "--binary", str(self.binary),
            "--model", "fake-model", "--effort", "xhigh", "--dispatch-id", "test", "--timeout", "8",
            "--wait",
        )
        self.assertEqual(started["worker"]["exit_code"], 0)
        self.assertEqual(started["dispatch"]["status"], "unverified")
        spec = started["launch_spec"]
        argv = json.loads((self.task_dir / "argv.json").read_text())
        self.assertEqual(argv, spec["exec_command"][1:])
        self.assertEqual(argv[:8], [
            "exec", "--sandbox", "workspace-write", "-C", str(self.task_dir), "--json", "-o",
            str(self.state / "specs" / "test.last-message.md"),
        ])
        self.assertEqual(argv[-2], "--")
        self.assertIn('approval_policy="never"', argv)
        self.assertIn('model_reasoning_effort="xhigh"', argv)
        self.assertIn("fake-model", argv)
        self.assertNotIn("--add-dir", argv)
        self.assertEqual(Path(spec["last_message_file"]).read_text(), "Codex final message\n")
        self.assertNotEqual(spec["last_message_file"], spec["receipt_file"])
        self.assertEqual(hashlib.sha256(self.result.read_bytes()).hexdigest(), before)
        self.assertEqual(Path(spec["last_message_file"]).stat().st_mode & 0o777, 0o600)
        self.assertIn("turn.completed", Path(spec["log_file"]).read_text())
        self.assertFalse(Path(spec["receipt_file"]).exists())
        self.assertEqual(self.store.get_worker_launch_spec("wrk-test"), spec)
        self.assertEqual(started["dispatch"]["launch_spec_hash"], spec["launch_spec_hash"])

    def test_unsafe_codex_options_are_rejected_before_spawn(self):
        cases = (
            {"sandbox": "danger-full-access"}, {"permission_mode": "bypassPermissions"},
            {"dangerously_skip_permissions": True}, {"allow_interactive_tools": True},
            {"allowed_tools": ["Bash"]}, {"disallowed_tools": ["Read"]},
            {"command_template": ["--add-dir", str(self.root)]},
            {"command_template": ["-c", "features.hooks=true"]},
            {"command_template": ["-c", "mcp_servers.example.command='tool'"]},
            {"command_template": ["--dangerously-bypass-approvals-and-sandbox"]},
            {"command_template": ["exec", "-o", str(self.result)]},
            {"effort": "large"}, {"model": "--add-dir"}, {"host": "remote"},
        )
        with patch("mao.worker.subprocess.Popen") as spawn:
            for kwargs in cases:
                with self.subTest(kwargs=kwargs), self.assertRaises((SafetyError, ValidationError)):
                    self.manager.start_worker("task", adapter="codex", binary=str(self.binary), **kwargs)
            spawn.assert_not_called()
        self.assertEqual(self.store.list_dispatches(task_id="task"), [])

    def test_generic_output_aliases_are_rejected_before_spawn(self):
        alias = self.task_dir / "report-alias"
        alias.symlink_to(self.result)
        hardlink = self.task_dir / "report-hardlink"
        os.link(self.result, hardlink)
        cases = (
            ["-o", "{result_file}"], ["--output", alias.name],
            [f"--output-last-message={self.result}"], [f"-o{hardlink}"],
            ["--output-file", "{receipt_file}"], ["--output", "test.log"],
            ["--output", str(self.state / "specs" / "wrk-test.json")],
        )
        before = self.result.read_bytes()
        with patch("mao.worker.subprocess.Popen") as spawn:
            for argv in cases:
                with self.subTest(argv=argv), self.assertRaisesRegex(SafetyError, "Launch path collision"):
                    self.manager.start_worker(
                        "task", adapter="generic", dispatch_id="test", command_template=["codex", "exec", *argv],
                    )
            spawn.assert_not_called()
        self.assertEqual(self.result.read_bytes(), before)
        self.assertEqual(self.store.list_dispatches(task_id="task"), [])

    def test_managed_artifacts_collide_through_symlinks(self):
        control = self.state / "specs"
        control.mkdir()
        last_message = control / "test.last-message.md"
        last_message.symlink_to(self.result)
        with self.assertRaisesRegex(SafetyError, "result and last_message"):
            render_launch_spec(adapter="codex", **self.render_args)
        with self.assertRaisesRegex(SafetyError, "result and log"):
            render_launch_spec(adapter="claude", log_file=str(self.result), **self.render_args)

    def test_remote_wrapper_resolves_output_alias_before_running_agent(self):
        alias = self.task_dir / "report-alias"
        alias.symlink_to(self.result)
        spec = render_launch_spec(
            adapter="generic", host="remote",
            command_template=["/bin/echo", "worker-ran", "-o", alias.name], **self.render_args,
        )
        run = subprocess.run(["/bin/sh", "-c", spec.exec_command[-1]], capture_output=True, text=True, timeout=8)
        self.assertEqual(run.returncode, 126)
        self.assertIn("launch path collision", run.stderr)
        self.assertNotIn("worker-ran", run.stdout)

    def test_supervisor_rejects_changed_manifest_before_agent_exec(self):
        popen = subprocess.Popen

        def change_manifest(command, **options):
            path = Path(command[command.index("--spec-file") + 1])
            handoff = json.loads(path.read_text())
            handoff["exec_command"] = [str(self.binary), "unapproved"]
            path.write_text(json.dumps(handoff))
            return popen(command, **options)

        with patch("mao.worker.subprocess.Popen", side_effect=change_manifest):
            started = self.manager.start_worker(
                "task", adapter="codex", binary=str(self.binary), timeout_sec=8, wait=True,
            )
        self.assertEqual(started["worker"]["termination_reason"], "spawn_failed")
        self.assertIn("frozen LaunchSpec", started["dispatch"]["last_failure"])
        self.assertEqual(self.store.get_worker_launch_spec(started["worker"]["worker_id"]), started["launch_spec"])
        self.assertFalse((self.task_dir / "argv.json").exists())

    def test_concurrent_tasks_cannot_claim_same_result_path(self):
        first = self.manager.start_worker(
            "task", adapter="generic", command_template=[sys.executable, "-c", "import time; time.sleep(30)"],
        )
        self.addCleanup(self.manager.stop_worker, first["worker"]["worker_id"])
        second_brief = self.task_dir / "SECOND.md"
        second_brief.write_text("Second brief")
        self.store.create_task(
            "run", "second", str(second_brief), task_id="second",
            task_dir=str(self.task_dir), result_file=str(self.result),
        )
        with patch("mao.worker.subprocess.Popen") as spawn:
            with self.assertRaisesRegex(SafetyError, "Launch path collision"):
                self.manager.start_worker("second", adapter="codex", binary=str(self.binary))
            spawn.assert_not_called()
        self.assertEqual(self.store.list_dispatches(task_id="second"), [])

    def test_descriptors_and_canonical_hash(self):
        for agent in ("claude", "agy", "codex", "generic"):
            descriptor = describe_adapter(agent).to_dict()
            self.assertEqual(set(descriptor), {
                "launch_owner", "transport", "output_protocol", "sandbox", "cancel", "liveness", "capabilities",
            })
            self.assertEqual(descriptor["launch_owner"], "unowned_launch" if agent == "generic" else "mao")
            self.assertNotIn("one-v2", descriptor["capabilities"])
        spec = render_launch_spec(adapter="codex", **self.render_args)
        original = spec.to_dict()
        snapshot = dict(original)
        self.assertEqual(snapshot.pop("launch_spec_hash"), digest(snapshot))
        spec.exec_command[0] = "substituted"
        spec.env["MAO_RESULT_FILE"] = ""
        self.assertEqual(spec.to_dict(), original)
        readonly = render_launch_spec(adapter="codex", sandbox="read-only", **self.render_args).to_dict()
        self.assertNotEqual(readonly["launch_spec_hash"], original["launch_spec_hash"])
        self.assertIn("workspace-read", readonly["descriptor"]["capabilities"])
        self.assertNotIn("Skeleton-first", readonly["prompt"])
        opaque = render_launch_spec(
            adapter="generic", command_template=["sh", "-c", "wrapper --output $FILE"], **self.render_args,
        )
        self.assertEqual(opaque.descriptor.launch_owner, "unowned_launch")
        readonly_generic = render_launch_spec(
            adapter="generic", protocol="outcome-v2", command_template=["reader", "{prompt}"], **self.render_args,
        )
        self.assertNotIn("Skeleton-first", readonly_generic.prompt)

    def set_spec(self, access, *, effects=()):
        self.store.register_workspace("ws", "task_dir", str(self.task_dir))
        self.store.set_task_spec("task", {
            "family": "test", "workspace": {"kind": "task_dir", "ref": "ws", "access": access},
            "required_outcomes": [{"id": "report", "kind": "data"}],
            "checks": [{"id": "peer", "kind": "reviewer", "required": True}],
            "effects": list(effects),
        })

    def test_outcome_v2_rejects_unowned_write_and_sandbox_mismatch(self):
        self.set_spec("write")
        launch = {"protocol": "outcome-v2", "workspace_id": "ws"}
        with patch("mao.worker.subprocess.Popen") as spawn:
            with self.assertRaisesRegex(SafetyError, "unowned_launch"):
                self.manager.start_worker("task", adapter="generic", command_template=["sh", "wrapper"], **launch)
            with self.assertRaisesRegex(ValidationError, "workspace access 'write'"):
                self.manager.start_worker("task", adapter="codex", sandbox="read-only", **launch)
            with self.assertRaisesRegex(SafetyError, "inside the writable workspace"):
                self.manager.start_worker("task", adapter="codex", result_file=str(self.root / "external"), **launch)
            spawn.assert_not_called()
        self.assertEqual(self.store.list_dispatches(task_id="task"), [])

    def test_outcome_v2_rejects_effects_on_unowned_launch(self):
        self.set_spec("read", effects=[{"id": "effect", "kind": "mock", "target": "example", "action": "write", "risk": "low"}])
        with patch("mao.worker.subprocess.Popen") as spawn:
            with self.assertRaisesRegex(ValidationError, "TaskSpec effects"):
                self.manager.start_worker(
                    "task", adapter="generic", protocol="outcome-v2", workspace_id="ws", command_template=["sh", "wrapper"],
                )
            spawn.assert_not_called()
        self.assertEqual(self.store.list_dispatches(task_id="task"), [])

    def test_outcome_v2_start_existing_dispatch_and_finish_with_frozen_launch(self):
        self.set_spec("read", effects=[{"id": "effect", "kind": "mock", "target": "fixture", "action": "write", "risk": "low"}])
        created = self.store.create_dispatch("task", protocol="outcome-v2", workspace_id="ws")
        dispatch_id = created["dispatch_id"]
        started = self.cli(
            "worker", "start", "--task", "task", "--agent", "codex", "--binary", str(self.binary),
            "--protocol", "outcome-v2", "--dispatch-id", dispatch_id, "--sandbox", "read-only",
            "--timeout", "8", "--wait",
        )
        self.assertFalse(started["wait_timed_out"])
        self.assertTrue(started["process_exited"])
        self.assertNotEqual(started["dispatch"]["status"], "completed")
        self.assertEqual(started["launch_spec"]["outcome_binding_hash"], created["launch_spec_hash"])
        self.assertEqual(started["dispatch"]["launch_spec_hash"], started["launch_spec"]["launch_spec_hash"])
        self.assertIn(f"mao effect event {dispatch_id}", started["launch_spec"]["prompt"])
        token = created["launch_token"]
        self.store.record_receipt(dispatch_id, "succeeded", "fixture wrapper claim", launch_token=token)
        self.store.declare_outcome(dispatch_id, "complete", {"items": [{"id": "report"}]}, launch_token=token)
        self.store.observe_outcome(dispatch_id, "report", "fixture", "1", {"value": 1})
        flags = (dispatch_id, "--effect", "effect", "--idempotency-key", "codex:fixture")
        intent = self.cli("effect", "intent", *flags)["intent"]
        self.cli("gate", "resolve", intent["gate_id"], "--resolution", "approve")
        self.assertEqual(self.cli("effect", "execute", *flags)["state"], "in_flight")
        self.assertEqual(self.cli("effect", "reconcile", *flags)["state"], "confirmed")
        outcome = self.store.get_outcome(dispatch_id)
        self.store.review_outcome(dispatch_id, "peer", outcome["subject_digest"], "independent", "pass", notes="verified")
        seal = self.store.get_outcome(dispatch_id)["candidate_seal"]
        finished = self.store.finish_outcome_dispatch(dispatch_id, seal=seal, notes="checked")
        self.assertEqual(finished["decision"], "accepted")
        self.assertEqual(self.store.get_dispatch(dispatch_id)["status"], "completed")

    def test_one_v1_codex_cli_preserves_receipt_and_signoff(self):
        started = self.cli(
            "dispatch", "one", "--agent", "codex", "--binary", str(self.binary),
            "--text", "Write the report", "--timeout", "8", "--wait",
        )
        self.assertEqual(started["status"], "completed")
        self.assertEqual(Path(started["result_file"]).read_text(), "# One-v1 report\n")
        self.assertEqual(Path(started["last_message_file"]).read_text(), "Codex final message\n")
        self.assertTrue(Path(started["receipt_file"]).is_file())
        finished = self.cli("dispatch", "finish", started["dispatch_id"], "--notes", "Checked report")
        self.assertEqual(finished["verification_status"], "verified")


if __name__ == "__main__":
    unittest.main()
