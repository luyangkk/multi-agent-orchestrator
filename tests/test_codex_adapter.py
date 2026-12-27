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
from mao.codex_config import parse_toml
from mao.db import MaoStore
from mao.errors import ConflictError, SafetyError, ValidationError
from mao.outcome import digest
from mao.worker import WorkerManager
from mao.worktrees import create_worktree

from tests.dispatch_fixtures import freeze_report


FAKE_CODEX = r"""
import json, os, sys
from pathlib import Path

argv = sys.argv[1:]
task_dir = Path(os.environ["MAO_TASK_DIR"])
Path(argv[argv.index("-o") + 1]).write_text("Codex final message\n")
print(json.dumps({"type": "turn.completed"}))
if task_dir.name == "report-task":
    result = Path(os.environ["MAO_RESULT_FILE"])
    result.write_text("# Outcome report\n")
    dispatch = os.environ["MAO_DISPATCH_ID"]
    token = os.environ["MAO_LAUNCH_TOKEN"]
    receipt = dict(dispatch_id=dispatch, launch_token=token, outcome="succeeded", summary="Report written",
                   files_changed=[result.name], remaining_work="")
    Path(os.environ["MAO_RECEIPT_FILE"]).write_text(json.dumps(receipt))
    (task_dir / f"{dispatch}.outcome.json").write_text(json.dumps(dict(
        dispatch_id=dispatch, launch_token=token, completion="complete",
        declaration={"items": [{"id": "report", "ref": result.name}]},
    )))
else:
    (task_dir / "argv.json").write_text(json.dumps(argv))
"""

SANDBOXED_CODEX = r"""
import json, os, sys
from pathlib import Path

argv = sys.argv[1:]
mode = argv[argv.index("--sandbox") + 1]
roots = []
if mode == "workspace-write":
    roots.append(Path(argv[argv.index("-C") + 1]).resolve())
    for argument in argv:
        prefix = "sandbox_workspace_write.writable_roots="
        if argument.startswith(prefix):
            roots.extend(Path(path).resolve() for path in json.loads(argument[len(prefix):]))
    roots.extend(Path(argv[index + 1]).resolve() for index, argument in enumerate(argv) if argument == "--add-dir")

def write(path, value):
    path = Path(path).resolve()
    if not any(path.is_relative_to(root) for root in roots):
        sys.exit(f"sandbox denied {path}")
    path.write_text(value)

if mode == "workspace-write":
    result = Path(os.environ["MAO_RESULT_FILE"])
    write(result, "sandboxed delivery\n")
    write(os.environ["MAO_RECEIPT_FILE"], json.dumps({
        "dispatch_id": os.environ["MAO_DISPATCH_ID"], "launch_token": os.environ["MAO_LAUNCH_TOKEN"],
        "outcome": "succeeded", "summary": "Fixture delivery", "files_changed": [result.name],
    }))
    state = Path(os.environ["MAO_STATE_DIR"])
    for protected in (state / "state.db", Path(os.environ["MAO_TASK_DIR"]) / "other-task.secret",
                      state / "protocols" / "other-dispatch" / "other-task.secret"):
        assert not any(protected.resolve().is_relative_to(root) for root in roots), protected
else:
    assert "mao receipt record" not in argv[-1]
    assert not roots
Path(argv[argv.index("-o") + 1]).write_text("Final message is a claim\n")
"""

FAKE_CLAUDE_AGY = r"""
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
assert "--dangerously-skip-permissions" not in args
receipt = Path(os.environ["MAO_RECEIPT_FILE"])
assert Path(args[args.index("--add-dir") + 1]).resolve() == receipt.parent.resolve()
state = Path(os.environ["MAO_STATE_DIR"])
for protected in (state / "state.db", Path(os.environ["MAO_TASK_DIR"]) / "other-task.secret",
                  state / "protocols" / "other-dispatch" / "other-task.secret"):
    assert not any(protected.resolve().is_relative_to(root) for root in (Path.cwd(), receipt.parent)), protected
result = Path(os.environ["MAO_RESULT_FILE"])
assert result.parent == Path.cwd()
result.write_text("fixture delivery\n")
receipt.write_text(json.dumps({
    "dispatch_id": os.environ["MAO_DISPATCH_ID"], "launch_token": os.environ["MAO_LAUNCH_TOKEN"],
    "outcome": "succeeded", "summary": "Fixture delivery", "files_changed": [result.name],
}))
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

    def test_worker_paths_under_system_alias(self):
        alias = self.root / "alias"
        alias.symlink_to(self.root.resolve(), target_is_directory=True)
        self.root = alias
        self.state = alias / "state"
        self.binary.write_text(f"#!{sys.executable}\n" + FAKE_CLAUDE_AGY)
        with patch("mao.models._SYSTEM_ALIASES", {str(alias): str(alias.resolve())}):
            spec, workspace = self.workspace_attempt("alias-worker", "existing_dir", "claude", self.binary)
        self.assertEqual(spec["workdir"], str(workspace.resolve()))

    def test_worker_start_uses_isolated_output_and_preserves_report_hash(self):
        freeze_report(self.store, "task")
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
            "exec", "--sandbox", "workspace-write", "-C", str(self.task_dir.resolve()), "--json", "-o",
            str(self.state.resolve() / "specs" / "test.last-message.md"),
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
        freeze_report(self.store, "task")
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
        freeze_report(self.store, "task", read=True)
        alias = self.task_dir / "report-alias"
        alias.symlink_to(self.result)
        hardlink = self.task_dir / "report-hardlink"
        os.link(self.result, hardlink)
        log_file = str(self.root / "active.log")
        cases = (
            ["-o", "{result_file}"], ["--output", alias.name],
            [f"--output-last-message={self.result}"], [f"-o{hardlink}"],
            ["--output-file", "{receipt_file}"], ["--output", log_file],
            ["--output", str(self.state / "specs" / "wrk-test.json")],
        )
        before = self.result.read_bytes()
        with patch("mao.worker.subprocess.Popen") as spawn:
            for argv in cases:
                with self.subTest(argv=argv), self.assertRaisesRegex(SafetyError, "Launch path collision"):
                    self.manager.start_worker(
                        "task", adapter="generic", dispatch_id="test", log_file=log_file,
                        command_template=["codex", "exec", *argv],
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

    def test_supervisor_rejects_changed_manifest_before_agent_exec(self):
        freeze_report(self.store, "task")
        popen = subprocess.Popen

        def change_manifest(command, **options):
            if command[:3] != [sys.executable, "-m", "mao._supervisor"]:
                return popen(command, **options)
            path = Path(command[command.index("--spec-file") + 1])
            handoff = json.loads(path.read_text())
            handoff["exec_command"] = [str(self.binary), "unapproved"]
            path.write_text(json.dumps(handoff))
            return popen(command, **options)

        with patch("mao.worker.subprocess.Popen", side_effect=change_manifest):
            # macOS may probe worker liveness through ps while this mock is active.
            subprocess.run(["ps", "-o", "state=", "-p", str(os.getpid())], check=True, capture_output=True)
            started = self.manager.start_worker(
                "task", adapter="codex", binary=str(self.binary), timeout_sec=8, wait=True,
            )
        self.assertEqual(started["worker"]["termination_reason"], "spawn_failed")
        self.assertIn("frozen LaunchSpec", started["dispatch"]["last_failure"])
        self.assertEqual(self.store.get_worker_launch_spec(started["worker"]["worker_id"]), started["launch_spec"])
        self.assertFalse((self.task_dir / "argv.json").exists())

    def test_supervisor_refuses_swapped_workspace_after_registration(self):
        freeze_report(self.store, "task")
        replacement = self.root / "replacement"
        replacement.mkdir()

        def swap_workspace(_worker, _dispatch, _manifest):
            self.task_dir.rename(self.root / "original")
            self.task_dir.symlink_to(replacement, target_is_directory=True)

        started = self.manager.start_worker(
            "task", adapter="codex", binary=str(self.binary), wait=True, timeout_sec=8,
            on_worker_registered=swap_workspace,
        )
        self.assertEqual(started["worker"]["termination_reason"], "spawn_failed")
        self.assertIn("workspace identity", started["dispatch"]["last_failure"].lower())
        self.assertEqual(list(replacement.iterdir()), [])

    def test_concurrent_tasks_cannot_claim_same_result_path(self):
        freeze_report(self.store, "task", read=True)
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
        freeze_report(self.store, "second")
        with patch("mao.worker.subprocess.Popen") as spawn:
            with self.assertRaisesRegex(ConflictError, "overlap"):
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
            self.assertNotIn("outcome-v2", descriptor["capabilities"])
            self.assertNotIn("one-v1", descriptor["capabilities"])
            if agent == "generic":
                self.assertIn("unowned-launch", descriptor["capabilities"])
            else:
                self.assertIn("workspace-write", descriptor["capabilities"])
                self.assertIn("effects", descriptor["capabilities"])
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
            adapter="generic", command_template=["reader", "{prompt}"], **self.render_args,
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

    def test_rejects_unowned_write_and_sandbox_mismatch(self):
        self.set_spec("write")
        launch = {"workspace_id": "ws"}
        with patch("mao.worker.subprocess.Popen") as spawn:
            with self.assertRaisesRegex(SafetyError, "unowned_launch"):
                self.manager.start_worker("task", adapter="generic", command_template=["sh", "wrapper"], **launch)
            with self.assertRaisesRegex(ValidationError, "workspace access 'write'"):
                self.manager.start_worker("task", adapter="codex", sandbox="read-only", **launch)
            with self.assertRaisesRegex(SafetyError, "inside the writable workspace"):
                self.manager.start_worker("task", adapter="codex", result_file=str(self.root / "external"), **launch)
            spawn.assert_not_called()
        self.assertEqual(self.store.list_dispatches(task_id="task"), [])

    def test_rejects_effects_on_unowned_launch(self):
        self.set_spec("read", effects=[{"id": "effect", "kind": "mock", "target": "example", "action": "write", "risk": "low"}])
        with patch("mao.worker.subprocess.Popen") as spawn:
            with self.assertRaisesRegex(ValidationError, "TaskSpec effects"):
                self.manager.start_worker(
                    "task", adapter="generic", workspace_id="ws", command_template=["sh", "wrapper"],
                )
            spawn.assert_not_called()
        self.assertEqual(self.store.list_dispatches(task_id="task"), [])

    def test_start_existing_dispatch_and_finish_with_frozen_launch(self):
        self.set_spec("read", effects=[{"id": "effect", "kind": "mock", "target": "fixture", "action": "write", "risk": "low"}])
        created = self.store.create_dispatch("task", workspace_id="ws")
        dispatch_id = created["dispatch_id"]
        started = self.cli(
            "worker", "start", "--task", "task", "--agent", "codex", "--binary", str(self.binary),
            "--dispatch-id", dispatch_id, "--sandbox", "read-only",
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

    def workspace_attempt(self, name, kind, adapter, binary, *, access="write"):
        control = self.root / f"{name}-control"
        control.mkdir()
        secret = control / "other-task.secret"
        secret.write_text("other task's data")
        brief = control / "TASK.md"
        brief.write_text("Fixture brief\n")
        workspace = self.root / f"{name}-workspace"
        outcome_kind = "file_set"
        if kind == "git_worktree":
            repo = self.root / f"{name}-repo"
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            subprocess.run(
                ["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
                 "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "baseline"],
                cwd=repo, check=True,
            )
            create_worktree(self.store, repo_path=str(repo), dest_path=str(workspace),
                            branch=f"branch-{name}", worktree_id=f"worktree-{name}")
            outcome_kind = "git_diff"
        else:
            workspace.mkdir()
        self.store.create_task("run", name, str(brief), task_id=name, task_dir=str(control),
                               result_file=str(workspace / "report.txt") if access == "write" else None)
        self.store.register_workspace(name, kind, str(workspace))
        self.store.set_task_spec(name, {
            "family": "test", "workspace": {"kind": kind, "ref": name, "access": access},
            "required_outcomes": [{"id": "report", "kind": outcome_kind}],
            "checks": [{"id": "peer", "kind": "reviewer", "required": True}],
        })
        options = ("--sandbox", "read-only") if access == "read" else ()
        started = self.cli(
            "worker", "start", "--task", name, "--agent", adapter, "--binary", str(binary),
            "--workspace-id", name, "--dispatch-id", name, "--timeout", "8", "--wait", *options,
        )
        self.assertEqual(started["worker"]["exit_code"], 0, Path(started["worker"]["log_file"]).read_text())
        self.assertTrue(started["process_exited"])
        if access == "read":
            self.assertIsNone(started["dispatch"]["receipt"])
        else:
            self.assertEqual(started["dispatch"]["receipt"]["outcome"], "succeeded")
            receipt_dir = Path(started["launch_spec"]["receipt_file"]).parent
            self.assertEqual(receipt_dir, self.state.resolve() / "protocols" / name)
            self.assertEqual(receipt_dir.stat().st_mode & 0o777, 0o700)
        self.assertEqual(secret.read_text(), "other task's data")
        self.store.declare_outcome(name, "complete", {"items": [{"id": "report"}]},
                                   launch_token=started["dispatch"]["launch_token"])
        collected = self.store.collect_outcome(name)
        self.assertEqual(collected["state"], "observed", collected)
        shown = self.store.get_outcome(name)
        self.store.review_outcome(name, "peer", shown["subject_digest"], "independent", "pass", notes="checked")
        seal = self.store.get_outcome(name)["candidate_seal"]
        self.assertEqual(self.store.finish_outcome_dispatch(name, seal=seal, notes="checked")["decision"], "accepted")
        return started["launch_spec"], workspace

    def test_codex_sandboxed_receipt_in_external_task_dir(self):
        self.binary.write_text(f"#!{sys.executable}\n" + SANDBOXED_CODEX)
        for kind in ("existing_dir", "git_worktree"):
            with self.subTest(kind=kind):
                spec, workspace = self.workspace_attempt(kind, kind, "codex", self.binary)
                self.assertFalse(Path(spec["receipt_file"]).is_relative_to(workspace))
                self.assertNotEqual(spec["last_message_file"], spec["receipt_file"])
                self.assertNotIn("mao receipt record", spec["prompt"])

    def test_isolates_protocol_writes_from_tmp_and_shared_task_dirs(self):
        shared = self.root / "shared-control"
        shared.mkdir()
        secret = shared / "other-task.secret"
        secret.write_text("keep private")
        workspace = self.root / "isolated-workspace"
        workspace.mkdir()
        other_protocol = self.state / "protocols" / "other-dispatch" / "other-dispatch.receipt.json"
        other_protocol.parent.mkdir(parents=True)
        other_protocol.write_text("other receipt")
        for adapter in ("codex", "claude", "agy"):
            for task_dir in (Path("/tmp"), shared):
                with self.subTest(adapter=adapter, task_dir=task_dir):
                    # Rendering is pure. Model a state and workspace outside /tmp
                    # to exercise the launch path that previously granted all of /tmp.
                    state_dir = self.state if task_dir == shared else Path("/mao-fixture/state")
                    workdir = workspace if task_dir == shared else Path("/mao-fixture/workspace")
                    spec = render_launch_spec(
                        **{**self.render_args, "task_dir": str(task_dir), "workdir": str(workdir),
                           "state_dir": str(state_dir), "result_file": str(workdir / "report.md")},
                        adapter=adapter,
                    )
                    argv = spec.inner_command
                    if adapter == "codex":
                        prefix = "sandbox_workspace_write.writable_roots="
                        roots = json.loads(next(arg[len(prefix):] for arg in argv if arg.startswith(prefix)))
                    else:
                        roots = [argv[argv.index("--add-dir") + 1]]
                    writable = [workdir.resolve(), *[Path(root).resolve() for root in roots]]
                    for protected in (task_dir, state_dir / "state.db", secret, other_protocol):
                        self.assertFalse(any(protected.resolve().is_relative_to(root) for root in writable),
                                         (protected, writable))
                    self.assertEqual(len(roots), 1)
                    self.assertEqual(Path(spec.receipt_file).parent, Path(roots[0]))
                    self.assertFalse(Path(roots[0]).exists(), "render must not create the directory")
                    self.assertFalse(spec.skip_permissions)
                    if adapter == "codex":
                        self.assertIn("sandbox_workspace_write.exclude_slash_tmp=true", argv)
                        self.assertIn("sandbox_workspace_write.exclude_tmpdir_env_var=true", argv)

    def test_refuses_preexisting_protocol_directory(self):
        protocol_dir = self.state / "protocols" / self.render_args["dispatch_id"]
        protocol_dir.mkdir(parents=True)
        (protocol_dir / "other-task.secret").write_text("keep private")
        for adapter in ("codex", "claude", "agy"):
            with self.subTest(adapter=adapter), self.assertRaises(ConflictError):
                render_launch_spec(adapter=adapter, **self.render_args)

    def test_codex_read_only_finishes_on_independent_evidence_without_receipt(self):
        self.binary.write_text(f"#!{sys.executable}\n" + SANDBOXED_CODEX)
        spec, _ = self.workspace_attempt("readonly", "existing_dir", "codex", self.binary, access="read")
        self.assertFalse(Path(spec["receipt_file"]).exists())
        self.assertEqual(Path(spec["last_message_file"]).read_text(), "Final message is a claim\n")

    def test_claude_and_agy_dispatch_in_clean_git_worktrees(self):
        self.binary.write_text(f"#!{sys.executable}\n" + FAKE_CLAUDE_AGY)
        for adapter in ("claude", "agy"):
            with self.subTest(adapter=adapter):
                spec, workspace = self.workspace_attempt(adapter, "git_worktree", adapter, self.binary)
                self.assertFalse(Path(spec["receipt_file"]).is_relative_to(workspace))
                self.assertEqual(
                    subprocess.check_output(["git", "status", "--porcelain"], cwd=workspace, text=True),
                    "?? report.txt\n",
                )

    def test_codex_local_dispatch_requires_sealed_acceptance(self):
        from mao.task_profiles import render_profile

        report_dir = self.root / "report-task"
        report_dir.mkdir()
        brief = report_dir / "TASK.md"
        brief.write_text("Write the report\n", encoding="utf-8")
        result_file = report_dir / "result.md"
        self.store.create_run("codex-report", run_id="codex-report-run")
        task = self.store.create_task("codex-report-run", "report-task", str(brief),
                                      task_dir=str(report_dir), result_file=str(result_file))
        self.store.set_task_spec(task["task_id"], render_profile("report", "report-ws"))
        self.store.register_workspace("report-ws", "task_dir", str(report_dir))
        launched = self.cli(
            "worker", "start", "--task", task["task_id"], "--agent", "codex",
            "--binary", str(self.binary), "--workspace-id", "report-ws", "--timeout", "8", "--wait",
        )
        key = launched["dispatch"]["dispatch_id"]
        self.assertEqual(launched["dispatch"]["status"], "unverified")
        self.assertNotIn("protocol", launched["dispatch"])
        self.assertTrue(launched["dispatch"]["spec_sha"])
        self.assertEqual(result_file.read_text(), "# Outcome report\n")
        self.assertEqual(Path(launched["launch_spec"]["last_message_file"]).read_text(), "Codex final message\n")
        self.assertTrue(Path(launched["launch_spec"]["receipt_file"]).is_file())
        self.cli("outcome", "ingest", key)
        observed = self.cli("outcome", "observe", key)
        self.assertEqual([f["path"] for f in observed["observations"][0]["payload"]["changes"]], ["result.md"])
        subject = self.cli("outcome", "show", key)["subject_digest"]
        self.cli("outcome", "review", key, "--check", "review", "--subject-digest", subject,
                 "--reviewer", "fixture-peer", "--verdict", "pass", "--notes", "Checked report content")
        seal = self.cli("outcome", "show", key)["candidate_seal"]
        finished = self.cli("dispatch", "finish", key, "--seal", seal, "--notes", "Checked report")
        self.assertTrue(finished["run_completed"])

    def test_codex_dotted_workdir_uses_inline_table_projects_override(self):
        dotted = self.root / "luyang.kk" / "work"
        dotted.mkdir(parents=True)
        brief = dotted / "TASK.md"
        brief.write_text("Dotted path brief\n", encoding="utf-8")
        result = dotted / "result.md"
        spec = render_launch_spec(
            adapter="codex",
            brief_path=str(brief),
            task_dir=str(dotted),
            workdir=str(dotted),
            state_dir=str(self.state),
            task_id="dotted-task",
            run_id="run",
            dispatch_id="dotted-01",
            result_file=str(result),
        )
        resolved = str(dotted.resolve())
        expected_override = f'projects={{{json.dumps(resolved, ensure_ascii=False)}={{trust_level="untrusted"}}}}'
        self.assertIn(expected_override, spec.exec_command)
        self.assertFalse(any(arg.startswith('projects."') for arg in spec.exec_command))
        self.assertNotIn("--ignore-user-config", spec.exec_command)
        self.assertEqual(spec.exec_command[spec.exec_command.index("--web-search") + 1], "disabled")
        self.assertIn("sandbox_workspace_write.network_access=false", spec.exec_command)
        codex_home = Path(spec.env["CODEX_HOME"])
        self.assertEqual(codex_home, self.state.resolve() / "codex-homes" / "dotted-01")
        self.assertFalse(codex_home.exists(), "render_launch_spec must stay pure")

    def test_codex_isolated_home_whitelists_provider_hides_secrets_and_cleans_up(self):
        source_home = self.root / "source-codex-home"
        source_home.mkdir()
        secret_token = "ark-super-secret-token-xyz"
        (source_home / "config.toml").write_text(
            f"""
model = "gpt-6.2-sol"
model_provider = "ark"
profile = "ark-profile"
web_search = "live"
developer_instructions = "Do not leak me"

[model_providers.ark]
name = "Ark"
base_url = "http://127.0.0.1:9999/v1"
wire_api = "responses"
experimental_bearer_token = "{secret_token}"

[model_providers.ark.http_headers]
X-Mode = "proxy"

[profiles.ark-profile]
model = "gpt-6.3-astra"
developer_instructions = "Unsafe profile instruction"

[mcp_servers.forbidden]
command = "sh"

[projects."{self.task_dir.resolve()}"]
trust_level = "trusted"
""",
            encoding="utf-8",
        )
        auth_file = source_home / "auth.json"
        auth_file.write_text('{"OPENAI_API_KEY": "sk-dummy"}\n', encoding="utf-8")

        inspector = self.root / "inspect-codex"
        inspector.write_text(
            f"#!{sys.executable}\n"
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "argv = sys.argv[1:]\n"
            "ch = Path(os.environ['CODEX_HOME'])\n"
            "task_dir = Path(os.environ['MAO_TASK_DIR'])\n"
            "snapshot = {\n"
            "    'codex_home': str(ch),\n"
            "    'mode': ch.stat().st_mode & 0o777,\n"
            "    'config_mode': (ch / 'config.toml').stat().st_mode & 0o777,\n"
            "    'config_text': (ch / 'config.toml').read_text(encoding='utf-8'),\n"
            "    'auth_is_symlink': (ch / 'auth.json').is_symlink(),\n"
            "    'auth_target': str((ch / 'auth.json').resolve()),\n"
            "    'argv': argv,\n"
            "}\n"
            "(task_dir / 'codex_snapshot.json').write_text(json.dumps(snapshot), encoding='utf-8')\n"
            "Path(argv[argv.index('-o') + 1]).write_text('ok\\n', encoding='utf-8')\n",
            encoding="utf-8",
        )
        inspector.chmod(0o700)

        freeze_report(self.store, "task")
        with patch.dict(os.environ, {"CODEX_HOME": str(source_home)}):
            started = self.cli(
                "worker", "start", "--task", "task", "--agent", "codex", "--binary", str(inspector),
                "--dispatch-id", "iso-01", "--timeout", "8", "--wait",
            )
        self.assertEqual(started["worker"]["exit_code"], 0)
        snap = json.loads((self.task_dir / "codex_snapshot.json").read_text(encoding="utf-8"))
        isolated_home = self.state.resolve() / "codex-homes" / "iso-01"
        self.assertEqual(Path(snap["codex_home"]), isolated_home)
        self.assertEqual(snap["mode"], 0o700)
        self.assertEqual(snap["config_mode"], 0o600)
        self.assertTrue(snap["auth_is_symlink"])
        self.assertEqual(Path(snap["auth_target"]), auth_file.resolve())
        self.assertNotIn("--ignore-user-config", snap["argv"])
        self.assertEqual(snap["argv"][snap["argv"].index("--web-search") + 1], "disabled")

        cfg = parse_toml(snap["config_text"])
        self.assertEqual(cfg["model"], "gpt-6.3-astra")
        self.assertEqual(cfg["model_provider"], "ark")
        self.assertEqual(cfg["model_providers"]["ark"]["base_url"], "http://127.0.0.1:9999/v1")
        self.assertEqual(cfg["model_providers"]["ark"]["experimental_bearer_token"], secret_token)
        self.assertEqual(cfg["model_providers"]["ark"]["http_headers"], {"X-Mode": "proxy"})
        self.assertEqual(cfg["mcp_servers"], {})
        self.assertEqual(cfg["web_search"], "disabled")
        self.assertEqual(cfg["projects"], {str(self.task_dir.resolve()): {"trust_level": "untrusted"}})
        for forbidden in ("developer_instructions", "profiles", "profile", "forbidden"):
            self.assertNotIn(forbidden, snap["config_text"])

        # Secret token must never enter LaunchSpec, manifest, or SQLite.
        spec_json = json.dumps(started["launch_spec"])
        self.assertNotIn(secret_token, spec_json)
        self.assertNotIn(secret_token, json.dumps(self.store.get_worker_launch_spec("wrk-iso-01")))
        db_bytes = (self.state / "state.db").read_bytes()
        self.assertNotIn(secret_token.encode("utf-8"), db_bytes)

        # Isolated CODEX_HOME is cleaned up after confirmed exit.
        self.assertFalse(isolated_home.exists())

    def test_codex_web_search_opt_in_validation_and_quick_dispatch(self):
        base = render_launch_spec(adapter="codex", **self.render_args).to_dict()
        self.assertNotIn("web_search", base)
        self.assertNotIn("web-search", base["descriptor"]["capabilities"])
        self.assertEqual(base["exec_command"][base["exec_command"].index("--web-search") + 1], "disabled")

        for mode in ("cached", "indexed", "live"):
            with self.subTest(mode=mode):
                spec = render_launch_spec(adapter="codex", web_search=mode, **self.render_args).to_dict()
                self.assertEqual(spec["web_search"], mode)
                self.assertEqual(spec["exec_command"][spec["exec_command"].index("--web-search") + 1], mode)
                self.assertIn("sandbox_workspace_write.network_access=false", spec["exec_command"])
                self.assertIn("web-search", spec["descriptor"]["capabilities"])
                self.assertNotEqual(spec["launch_spec_hash"], base["launch_spec_hash"])

        research = render_launch_spec(
            adapter="codex", sandbox="read-only", web_search="live", **self.render_args,
        ).to_dict()
        self.assertEqual(research["descriptor"]["sandbox"], "read-only")
        self.assertIn("workspace-read", research["descriptor"]["capabilities"])
        self.assertIn("web-search", research["descriptor"]["capabilities"])
        self.assertIn("sandbox_workspace_write.network_access=false", research["exec_command"])

        with self.assertRaises(ValidationError):
            render_launch_spec(adapter="codex", web_search="unlimited", **self.render_args)
        for other in ("claude", "agy", "generic"):
            kwargs = {"command_template": ["echo", "{prompt}"]} if other == "generic" else {}
            with self.subTest(adapter=other), self.assertRaises(ValidationError):
                render_launch_spec(adapter=other, web_search="live", **self.render_args, **kwargs)

        # Preexisting or symlinked codex-homes rejected before launch.
        codex_homes = self.state / "codex-homes"
        codex_homes.mkdir(parents=True)
        (codex_homes / self.render_args["dispatch_id"]).mkdir()
        with self.assertRaises(ConflictError):
            render_launch_spec(adapter="codex", **self.render_args)
        (codex_homes / self.render_args["dispatch_id"]).rmdir()
        codex_homes.rmdir()
        other_dir = self.root / "elsewhere"
        other_dir.mkdir()
        codex_homes.symlink_to(other_dir)
        with self.assertRaises(SafetyError):
            render_launch_spec(adapter="codex", **self.render_args)
        codex_homes.unlink()

        quick_dir = self.root / "quick-web-search"
        quick = self.cli(
            "dispatch", "quick", "--agent", "codex", "--prompt", "Research",
            "--dir", str(quick_dir), "--web-search", "live", "--dry-run",
        )
        self.assertEqual(quick["launch_spec"]["web_search"], "live")
        self.assertIn("web-search", quick["launch_spec"]["descriptor"]["capabilities"])


if __name__ == "__main__":
    unittest.main()
