"""Unit tests for adapter launch options, prompt rendering, and SSH alias validation."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from mao.adapters import (
    build_worker_prompt,
    render_launch_spec,
    validate_ssh_host,
)
from mao.errors import SafetyError, ValidationError


def _flag_value(cmd: list[str], flag: str) -> str:
    idx = cmd.index(flag)
    return cmd[idx + 1]


class TestAdaptersAndSSH(unittest.TestCase):
    """Verify safe command rendering, permission guards, brief enforcement, and SSH wrapping."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="mao-test-adapters-")
        self.tmp_dir = Path(self._tmp.name).resolve()
        self.state_dir = self.tmp_dir / "state"
        self.task_dir = self.tmp_dir / "tasks" / "demo"
        self.task_dir.mkdir(parents=True, exist_ok=True)
        self.brief_path = self.task_dir / "TASK.md"
        self.brief_path.write_text("# Demo Brief\nDo the work.\n", encoding="utf-8")
        self.result_file = str(self.task_dir / "RESULT.md")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_kwargs(self, **overrides: object) -> dict:
        kwargs = {
            "brief_path": str(self.brief_path),
            "dispatch_id": "2026-12-14-demo-01",
            "task_id": "run-1-demo",
            "run_id": "run-1",
            "task_dir": str(self.task_dir),
            "workdir": str(self.task_dir),
            "state_dir": str(self.state_dir),
            "result_file": self.result_file,
        }
        kwargs.update(overrides)
        return kwargs

    # ------------------------------------------------------------------
    # Claude adapter
    # ------------------------------------------------------------------

    def test_claude_defaults_and_safety_flags(self) -> None:
        spec = render_launch_spec(adapter="claude", **self._base_kwargs())
        cmd = spec.exec_command

        self.assertEqual(cmd[0], "claude")
        self.assertEqual(cmd[1], "-p")
        self.assertEqual(_flag_value(cmd, "--permission-mode"), "dontAsk")
        self.assertEqual(_flag_value(cmd, "--allowedTools"), "Read,Glob,Grep,Edit,Write")
        self.assertEqual(
            _flag_value(cmd, "--disallowedTools"),
            "Bash,AskUserQuestion,NotebookEdit",
        )
        self.assertNotIn("--dangerously-skip-permissions", cmd)
        self.assertFalse(spec.skip_permissions)
        self.assertEqual(spec.permission_mode, "dontAsk")
        self.assertEqual(spec.allowed_tools, ["Read", "Glob", "Grep", "Edit", "Write"])
        self.assertEqual(spec.disallowed_tools, ["Bash", "AskUserQuestion", "NotebookEdit"])
        self.assertEqual(cmd[-2], "--no-session-persistence")
        self.assertEqual(cmd[-1], spec.prompt)

    def test_claude_granting_bash_removes_only_bash_from_disallowed(self) -> None:
        spec = render_launch_spec(
            adapter="claude",
            allowed_tools=["Read", "Edit", "Bash"],
            **self._base_kwargs(),
        )
        cmd = spec.exec_command
        self.assertEqual(_flag_value(cmd, "--allowedTools"), "Read,Edit,Bash")
        self.assertEqual(_flag_value(cmd, "--disallowedTools"), "AskUserQuestion,NotebookEdit")
        self.assertNotIn("Bash", spec.disallowed_tools)
        self.assertIn("AskUserQuestion", spec.disallowed_tools)
        self.assertIn("NotebookEdit", spec.disallowed_tools)

        # Scoped Bash(...) grant should also remove Bash from disallowedTools
        scoped = render_launch_spec(
            adapter="claude",
            allowed_tools=["Read", "Bash(git status)"],
            **self._base_kwargs(),
        )
        self.assertEqual(
            _flag_value(scoped.exec_command, "--disallowedTools"),
            "AskUserQuestion,NotebookEdit",
        )

    def test_claude_rejects_permission_bypass(self) -> None:
        for bypass, skip in (("bypassPermissions", False), ("bypassPermissions", True), (None, True)):
            with self.subTest(bypass=bypass, skip=skip):
                with self.assertRaises(SafetyError):
                    render_launch_spec(
                        adapter="claude", permission_mode=bypass,
                        dangerously_skip_permissions=skip, **self._base_kwargs(),
                    )

    def test_claude_option_placement_before_final_prompt(self) -> None:
        spec = render_launch_spec(
            adapter="claude",
            model="claude-sonnet-4-6",
            effort="high",
            **self._base_kwargs(),
        )
        cmd = spec.exec_command
        self.assertEqual(_flag_value(cmd, "--model"), "claude-sonnet-4-6")
        self.assertEqual(_flag_value(cmd, "--effort"), "high")
        self.assertEqual(_flag_value(cmd, "--add-dir"), str(Path(spec.receipt_file).parent))

        idx_model = cmd.index("--model")
        idx_effort = cmd.index("--effort")
        idx_add_dir = cmd.index("--add-dir")
        idx_no_persist = cmd.index("--no-session-persistence")
        idx_prompt = len(cmd) - 1

        self.assertEqual(cmd[idx_prompt], spec.prompt)
        self.assertEqual(idx_no_persist, idx_prompt - 1)
        self.assertLess(idx_model, idx_no_persist)
        self.assertLess(idx_effort, idx_no_persist)
        self.assertLess(idx_add_dir, idx_no_persist)

    # ------------------------------------------------------------------
    # AGY adapter
    # ------------------------------------------------------------------

    def test_agy_defaults_options_and_safety_guard(self) -> None:
        spec = render_launch_spec(
            adapter="agy",
            model="gemini-2.5-pro",
            effort="medium",
            timeout_sec=120,
            **self._base_kwargs(),
        )
        cmd = spec.exec_command
        self.assertEqual(cmd[0], "agy")
        self.assertEqual(_flag_value(cmd, "--mode"), "accept-edits")
        self.assertIn("--sandbox", cmd)
        self.assertNotIn("--dangerously-skip-permissions", cmd)
        self.assertEqual(_flag_value(cmd, "--print-timeout"), "120s")
        self.assertEqual(_flag_value(cmd, "--model"), "gemini-2.5-pro")
        self.assertEqual(_flag_value(cmd, "--effort"), "medium")
        self.assertEqual(_flag_value(cmd, "--add-dir"), str(Path(spec.receipt_file).parent))
        self.assertEqual(cmd[-2], "-p")
        self.assertEqual(cmd[-1], spec.prompt)

        # bypassPermissions without opt-in raises SafetyError
        with self.assertRaises(SafetyError):
            render_launch_spec(
                adapter="agy",
                permission_mode="bypassPermissions",
                dangerously_skip_permissions=False,
                **self._base_kwargs(),
            )

    # ------------------------------------------------------------------
    # Generic adapter
    # ------------------------------------------------------------------

    def test_generic_placeholders_validation_and_skip_flag_safety(self) -> None:
        # Empty or missing template rejected
        with self.assertRaises(ValidationError):
            render_launch_spec(adapter="generic", command_template=[], **self._base_kwargs())
        with self.assertRaises(ValidationError):
            render_launch_spec(adapter="generic", command_template=None, **self._base_kwargs())

        # Embedded --dangerously-skip-permissions rejected without opt-in
        with self.assertRaises(SafetyError):
            render_launch_spec(
                adapter="generic",
                command_template=["my-agent", "--dangerously-skip-permissions", "{brief}"],
                dangerously_skip_permissions=False,
                **self._base_kwargs(),
            )

        # Placeholder substitution works for all documented tokens
        spec = render_launch_spec(
            adapter="generic",
            command_template=[
                "run-worker",
                "--brief={brief}",
                "--dispatch",
                "{dispatch_id}",
                "--task-dir",
                "{task_dir}",
                "--result",
                "{result_file}",
                "--receipt",
                "{receipt_file}",
            ],
            **self._base_kwargs(),
        )
        expected_receipt = str(self.task_dir / "2026-12-14-demo-01.receipt.json")
        self.assertEqual(
            spec.exec_command,
            [
                "run-worker",
                f"--brief={self.brief_path}",
                "--dispatch",
                "2026-12-14-demo-01",
                "--task-dir",
                str(self.task_dir),
                "--result",
                self.result_file,
                "--receipt",
                expected_receipt,
            ],
        )

        self.assertFalse(spec.skip_permissions)

    # ------------------------------------------------------------------
    # Brief-file enforcement & prompt content
    # ------------------------------------------------------------------

    def test_missing_local_brief_rejected_and_prompt_embeds_metadata_retry_and_receipt(self) -> None:
        missing_brief = str(self.task_dir / "DOES_NOT_EXIST.md")
        with self.assertRaises(ValidationError):
            render_launch_spec(
                adapter="claude",
                **self._base_kwargs(brief_path=missing_brief),
            )

        with self.assertRaisesRegex(ValidationError, "dispatch ssh"):
            render_launch_spec(adapter="claude", host="build-host", **self._base_kwargs())

        # Prompt embeds brief path, dispatch ID, retry context, and receipt instructions
        prompt = build_worker_prompt(
            brief_path=str(self.brief_path),
            dispatch_id="2026-12-14-demo-02",
            task_id="run-1-demo",
            task_dir=str(self.task_dir),
            result_file=self.result_file,
            retry_of="2026-12-14-demo-01",
            change_summary="Narrowed scope to top-5 competitors",
        )
        self.assertIn(str(self.brief_path), prompt)
        self.assertIn("2026-12-14-demo-02", prompt)
        self.assertIn("2026-12-14-demo-01", prompt)
        self.assertIn("Narrowed scope to top-5 competitors", prompt)
        self.assertIn("launch_token", prompt)
        self.assertIn(str(self.task_dir / "2026-12-14-demo-02.receipt.json"), prompt)

    def test_prompt_carries_ingestible_schema_examples(self) -> None:
        """Regression: workers guessed {"path": ...} and remaining_work: [] because
        the worker prompt named fields without a schema example."""
        import json

        from mao.outcome import canonical_declaration

        prompt = build_worker_prompt(
            brief_path=str(self.brief_path),
            dispatch_id="2026-12-19-demo-01",
            task_id="run-1-demo",
            task_dir=str(self.task_dir),
            result_file=self.result_file,
        )
        examples = [
            json.loads(line.strip())
            for line in prompt.splitlines()
            if line.strip().startswith('{"dispatch_id"')
        ]
        self.assertEqual(len(examples), 2)
        receipt, envelope = examples
        self.assertEqual(receipt["dispatch_id"], "2026-12-19-demo-01")
        self.assertIn(receipt["outcome"], ("succeeded", "failed"))
        self.assertIsInstance(receipt["summary"], str)
        self.assertIsInstance(receipt["files_changed"], list)
        self.assertIsInstance(receipt["remaining_work"], str)
        self.assertIn(
            envelope["completion"],
            ("complete", "no_op", "partial", "failed", "unknown"),
        )
        item = envelope["declaration"]["items"][0]
        self.assertIn("ref", item)
        self.assertNotIn("path", item)
        spec = {"required_outcomes": [{"id": item["id"], "kind": "file_set"}]}
        canonical_declaration(envelope["declaration"], spec)

    def test_prompt_injects_required_outcome_ids_for_all_profiles_and_multi_outcome(self) -> None:
        import json

        from mao import task_profiles
        from mao.outcome import canonical_declaration

        for profile_name in task_profiles.list_profiles():
            spec = task_profiles.render_profile(profile_name, "ws-1")
            expected_id = spec["required_outcomes"][0]["id"]
            for protocol_mode in ("combined", "standard"):
                with self.subTest(profile=profile_name, protocol_mode=protocol_mode):
                    prompt = build_worker_prompt(
                        brief_path=str(self.brief_path),
                        dispatch_id="2026-12-27-prof-01",
                        task_id="run-1-prof",
                        task_dir=str(self.task_dir),
                        result_file=self.result_file,
                        required_outcomes=spec["required_outcomes"],
                        workdir=str(self.task_dir),
                        protocol_mode=protocol_mode,
                    )
                    self.assertIn(f"- Required Outcomes: {expected_id} ({spec['required_outcomes'][0]['kind']})", prompt)
                    self.assertNotIn('"id": "deliverable"', prompt)
                    examples = [
                        json.loads(line.strip())
                        for line in prompt.splitlines()
                        if line.strip().startswith('{"dispatch_id"')
                    ]
                    envelope = examples[0] if protocol_mode == "combined" else examples[1]
                    items = envelope["declaration"]["items"]
                    self.assertEqual(len(items), 1)
                    self.assertEqual(items[0]["id"], expected_id)
                    canonical_declaration(envelope["declaration"], spec)

        multi_spec = {
            "required_outcomes": [
                {"id": "changes", "kind": "git_diff"},
                {"id": "report", "kind": "structured", "params": {"path": "report.json"}},
            ]
        }
        for protocol_mode in ("combined", "standard"):
            with self.subTest(multi=True, protocol_mode=protocol_mode):
                prompt = build_worker_prompt(
                    brief_path=str(self.brief_path),
                    dispatch_id="2026-12-27-multi-01",
                    task_id="run-1-multi",
                    task_dir=str(self.task_dir),
                    result_file=self.result_file,
                    required_outcomes=multi_spec["required_outcomes"],
                    workdir=str(self.task_dir),
                    protocol_mode=protocol_mode,
                )
                self.assertIn("- Required Outcomes: changes (git_diff), report (structured)", prompt)
                examples = [
                    json.loads(line.strip())
                    for line in prompt.splitlines()
                    if line.strip().startswith('{"dispatch_id"')
                ]
                envelope = examples[0] if protocol_mode == "combined" else examples[1]
                self.assertEqual(
                    envelope["declaration"]["items"],
                    [{"id": "changes"}, {"id": "report", "ref": "report.json"}],
                )
                canonical_declaration(envelope["declaration"], multi_spec)

        launch = render_launch_spec(
            adapter="claude",
            required_outcomes=[{"id": "report", "kind": "file_set"}],
            **self._base_kwargs(),
        )
        self.assertIn("- Required Outcomes: report (file_set)", launch.prompt)
        self.assertNotIn('"id": "deliverable"', launch.prompt)

    def test_prompt_prefix_across_adapters_and_validation(self) -> None:
        # Single-line slash command becomes the literal first token on line 1 for agy
        agy_spec = render_launch_spec(
            adapter="agy",
            prompt_prefix="  /boost  ",
            **self._base_kwargs(),
        )
        self.assertEqual(agy_spec.prompt_prefix, "/boost")
        self.assertTrue(agy_spec.prompt.startswith("/boost Read the task brief at "))
        self.assertEqual(agy_spec.exec_command[-2], "-p")
        self.assertEqual(agy_spec.exec_command[-1], agy_spec.prompt)
        self.assertEqual(agy_spec.to_dict()["prompt_prefix"], "/boost")
        # Safety defaults stay intact
        self.assertIn("--sandbox", agy_spec.exec_command)
        self.assertNotIn("--dangerously-skip-permissions", agy_spec.exec_command)

        # Single-line slash command works identically for claude
        claude_spec = render_launch_spec(
            adapter="claude",
            prompt_prefix="/spawn",
            **self._base_kwargs(),
        )
        self.assertTrue(claude_spec.prompt.startswith("/spawn Read the task brief at "))
        self.assertEqual(claude_spec.exec_command[-1], claude_spec.prompt)
        self.assertEqual(_flag_value(claude_spec.exec_command, "--permission-mode"), "dontAsk")

        # Generic adapter receives prefixed prompt via {prompt} placeholder
        generic_spec = render_launch_spec(
            adapter="generic",
            prompt_prefix="/boost",
            command_template=["my-agent", "-p", "{prompt}"],
            **self._base_kwargs(),
        )
        self.assertEqual(generic_spec.exec_command[0], "my-agent")
        self.assertTrue(generic_spec.exec_command[2].startswith("/boost Read the task brief at "))

        # Multi-line prefix separates cleanly with blank line
        multi_spec = render_launch_spec(
            adapter="agy",
            prompt_prefix="Mode: deep\nBudget: strict",
            **self._base_kwargs(),
        )
        self.assertTrue(
            multi_spec.prompt.startswith("Mode: deep\nBudget: strict\n\nRead the task brief at ")
        )

        # Empty, whitespace-only, or NUL prefixes are rejected
        for bad_prefix in ("", "   ", "\t\n", "/boost\x00evil"):
            with self.subTest(prefix=bad_prefix):
                with self.assertRaises(ValidationError):
                    render_launch_spec(
                        adapter="agy",
                        prompt_prefix=bad_prefix,
                        **self._base_kwargs(),
                    )

    # ------------------------------------------------------------------
    # SSH wrapper
    # ------------------------------------------------------------------

    def test_ssh_wrapper_rejects_unsafe_hostnames(self) -> None:
        unsafe_hosts = [
            "-oProxyCommand=id",
            "-v",
            "user@host extra",
            " leading-space",
            "trailing-space ",
            "host;rm -rf /",
            "host$(whoami)",
            "host`id`",
            "host|cat",
            "host&sleep",
            "host\necho",
        ]
        for bad_host in unsafe_hosts:
            with self.subTest(host=bad_host):
                with self.assertRaises(SafetyError):
                    validate_ssh_host(bad_host)

    # ------------------------------------------------------------------
    # Batch 4 regressions: F-16 & A-05
    # ------------------------------------------------------------------

    def test_f16_generic_skip_permissions_scans_shell_strings_and_equals_forms(self) -> None:
        # Shell-embedded and =value skip-permissions flags rejected without explicit opt-in
        shell_templates = [
            ["/bin/sh", "-c", "claude --dangerously-skip-permissions {brief}"],
            ["/bin/sh", "-c", "claude '--dangerously-skip-permissions' {brief}"],
            ["claude", "--dangerously-skip-permissions=1", "{brief}"],
            ["claude", "--dangerously-skip-permissions=true", "{brief}"],
        ]
        for tmpl in shell_templates:
            with self.subTest(template=tmpl):
                with self.assertRaises(SafetyError):
                    render_launch_spec(
                        adapter="generic",
                        command_template=tmpl,
                        dangerously_skip_permissions=False,
                        **self._base_kwargs(),
                    )

        # Mentioning --dangerously-skip-permissions inside prompt text (via change_summary/prefix)
        # does NOT false-positive on a safe generic command template.
        spec_prompt_data = render_launch_spec(
            adapter="generic",
            command_template=["my-agent", "-p", "{prompt}"],
            retry_of="2026-12-14-demo-00",
            change_summary="Audit --dangerously-skip-permissions documentation",
            dangerously_skip_permissions=False,
            **self._base_kwargs(),
        )
        self.assertFalse(spec_prompt_data.skip_permissions)

    def test_a05_agy_rejects_bypass_and_claude_interactive_help(self) -> None:
        # bypassPermissions without opt-in remains SafetyError
        with self.assertRaises(SafetyError):
            render_launch_spec(
                adapter="agy",
                permission_mode="bypassPermissions",
                dangerously_skip_permissions=False,
                **self._base_kwargs(),
            )

        with self.assertRaises(SafetyError):
            render_launch_spec(
                adapter="agy", permission_mode="bypassPermissions",
                dangerously_skip_permissions=True, **self._base_kwargs(),
            )

        # CLI help clarifies Claude dontAsk behavior for --allow-interactive-tools
        from mao.cli import _build_parser

        parser = _build_parser()
        # Capture help for `worker start`
        import io
        from contextlib import redirect_stdout

        buf = io.StringIO()
        with redirect_stdout(buf):
            with self.assertRaises(SystemExit) as cm:
                parser.parse_args(["worker", "start", "--help"])
            self.assertEqual(cm.exception.code, 0)
        help_text = buf.getvalue()
        self.assertIn("--allow-interactive-tools", help_text)
        self.assertIn("dontAsk", help_text)
        self.assertIn("--allowed-tools", help_text)


if __name__ == "__main__":
    unittest.main()
