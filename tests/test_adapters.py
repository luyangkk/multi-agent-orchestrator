"""Unit tests for agent adapters (claude, agy, generic), brief/prompt enforcement, and SSH wrapping."""

from __future__ import annotations

from pathlib import Path
import os
import shlex
import stat
import subprocess
import sys
import tempfile
import time
import unittest

from mao._supervisor import is_pid_alive, terminate_process_group
from mao.adapters import (
    DEFAULT_REMOTE_PATH,
    build_worker_prompt,
    render_launch_spec,
    validate_ssh_host,
    wrap_ssh_command,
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

    def test_claude_bypass_permissions_safety_guard_and_opt_in(self) -> None:
        with self.assertRaises(SafetyError):
            render_launch_spec(
                adapter="claude",
                permission_mode="bypassPermissions",
                dangerously_skip_permissions=False,
                **self._base_kwargs(),
            )

        # Explicit opt-in includes --dangerously-skip-permissions
        spec = render_launch_spec(
            adapter="claude",
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertTrue(spec.skip_permissions)
        self.assertIn("--dangerously-skip-permissions", spec.exec_command)

        spec_explicit = render_launch_spec(
            adapter="claude",
            permission_mode="bypassPermissions",
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertIn("--dangerously-skip-permissions", spec_explicit.exec_command)
        self.assertEqual(_flag_value(spec_explicit.exec_command, "--permission-mode"), "bypassPermissions")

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
        self.assertEqual(_flag_value(cmd, "--add-dir"), str(self.task_dir))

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
        self.assertEqual(_flag_value(cmd, "--add-dir"), str(self.task_dir))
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

        # Explicit dangerously_skip_permissions includes flag and omits --sandbox
        spec_skip = render_launch_spec(
            adapter="agy",
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertIn("--dangerously-skip-permissions", spec_skip.exec_command)
        self.assertNotIn("--sandbox", spec_skip.exec_command)
        self.assertTrue(spec_skip.skip_permissions)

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

        # Never auto-injects --dangerously-skip-permissions even when opt-in is True
        spec_opt_in = render_launch_spec(
            adapter="generic",
            command_template=["my-agent", "{brief}"],
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertEqual(spec_opt_in.exec_command, ["my-agent", str(self.brief_path)])
        self.assertNotIn("--dangerously-skip-permissions", spec_opt_in.exec_command)
        self.assertFalse(spec_opt_in.skip_permissions)

        # Explicitly embedded --dangerously-skip-permissions is permitted only with opt-in
        spec_embedded_opt_in = render_launch_spec(
            adapter="generic",
            command_template=["my-agent", "--dangerously-skip-permissions", "{brief}"],
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertEqual(
            spec_embedded_opt_in.exec_command,
            ["my-agent", "--dangerously-skip-permissions", str(self.brief_path)],
        )
        self.assertTrue(spec_embedded_opt_in.skip_permissions)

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

        # Remote host does not require brief to exist locally
        remote_spec = render_launch_spec(
            adapter="claude",
            host="build-host",
            **self._base_kwargs(brief_path="/remote/tasks/demo/TASK.md"),
        )
        self.assertEqual(remote_spec.host, "build-host")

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
        self.assertIn("mao receipt record --dispatch 2026-12-14-demo-02", prompt)
        self.assertIn(str(self.task_dir / "2026-12-14-demo-02.receipt.json"), prompt)

    def test_outcome_v2_prompt_carries_ingestible_schema_examples(self) -> None:
        """Regression: workers guessed {"path": ...} and remaining_work: [] because
        the outcome-v2 prompt named fields without a schema example."""
        import json

        from mao.outcome import canonical_declaration

        prompt = build_worker_prompt(
            brief_path=str(self.brief_path),
            dispatch_id="2026-12-19-demo-01",
            task_id="run-1-demo",
            task_dir=str(self.task_dir),
            result_file=self.result_file,
            protocol="outcome-v2",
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

    def test_ssh_wrapper_quoting_env_path_workdir_and_timeout(self) -> None:
        spaced_workdir = "/srv/work dir/it's here"
        spec = render_launch_spec(
            adapter="generic",
            host="ops@gpu-box.internal",
            workdir=spaced_workdir,
            task_dir="/srv/work dir/task",
            brief_path="/srv/work dir/task/TASK.md",
            result_file="/srv/work dir/task/OUT.md",
            dispatch_id="2026-12-14-demo-01",
            task_id="run-1-demo",
            run_id="run-1",
            state_dir="/srv/state;dir",
            command_template=["python3", "worker.py", "{brief}"],
            timeout_sec=45,
        )
        cmd = spec.exec_command
        self.assertEqual(
            cmd[:7],
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", "--", "ops@gpu-box.internal"],
        )
        self.assertEqual(len(cmd), 8)
        remote_script = cmd[7]

        # Explicit PATH export
        self.assertIn(f'export PATH="{DEFAULT_REMOTE_PATH}${{PATH:+:$PATH}}"', remote_script)
        # Properly shell-quoted MAO_* environment variables
        self.assertIn(f"export MAO_STATE_DIR={shlex.quote('/srv/state;dir')}", remote_script)
        self.assertIn("export MAO_DISPATCH_ID=2026-12-14-demo-01", remote_script)
        self.assertIn(
            f"export MAO_BRIEF_PATH={shlex.quote('/srv/work dir/task/TASK.md')}",
            remote_script,
        )
        self.assertIn(
            f"export MAO_RECEIPT_FILE={shlex.quote('/srv/work dir/task/2026-12-14-demo-01.receipt.json')}",
            remote_script,
        )
        # Properly quoted cd <workdir>
        self.assertIn(f"cd {shlex.quote(spaced_workdir)} || exit 126", remote_script)
        # Remote timeout wrapper
        self.assertIn("exec timeout -k 5 45 ", remote_script)
        self.assertIn("exec gtimeout -k 5 45 ", remote_script)

        # Custom env_path preserves $HOME while escaping non-$HOME shell expansions
        custom_ssh = wrap_ssh_command(
            "build-host",
            ["echo", "ok"],
            workdir="/srv/work",
            env={"MAO_TEST": "a b'c"},
            env_path="$HOME/bin:$EVIL/bin",
        )
        self.assertIn('export PATH="$HOME/bin:\\$EVIL/bin${PATH:+:$PATH}"', custom_ssh[7])
        self.assertIn(f"export MAO_TEST={shlex.quote('a b' + chr(39) + 'c')}", custom_ssh[7])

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
                with self.assertRaises(SafetyError):
                    wrap_ssh_command(
                        bad_host,
                        ["echo", "hi"],
                        workdir="/tmp",
                        env={},
                    )

    def test_ssh_wrapper_python3_timeout_fallback_enforces_timeout_and_warns_without_tools(self) -> None:
        # 1. Generated remote script includes timeout, gtimeout, python3 fallback, and fallback warning
        ssh_cmd = wrap_ssh_command(
            "macbook",
            [sys.executable, "-c", "print('ok')"],
            workdir=str(self.task_dir),
            env={"MAO_TEST": "1"},
            timeout_sec=10,
        )
        remote_script = ssh_cmd[-1]
        self.assertIn("exec timeout -k 5 10 ", remote_script)
        self.assertIn("exec gtimeout -k 5 10 ", remote_script)
        self.assertIn("elif command -v python3 >/dev/null 2>&1; then exec python3 -c ", remote_script)
        self.assertIn("without remote timeout", remote_script)

        # Build an isolated PATH directory containing ONLY python3 (no timeout or gtimeout)
        fake_bin = self.tmp_dir / "only-python3-bin"
        fake_bin.mkdir(parents=True, exist_ok=True)
        (fake_bin / "python3").symlink_to(sys.executable)
        only_py_env = {"PATH": str(fake_bin)}

        # 2. Normal exit via python3 fallback preserves stdout, quoting, and exit code
        ok_cmd = wrap_ssh_command(
            "macbook",
            [sys.executable, "-c", "import sys; print('hi:' + sys.argv[1]); sys.exit(0)", "a 'b' $HOME"],
            workdir=str(self.task_dir),
            env={"MAO_SAMPLE": "val"},
            env_path=str(fake_bin),
            timeout_sec=10,
        )
        ok_proc = subprocess.run(
            ["/bin/sh", "-c", ok_cmd[-1]],
            env=only_py_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(ok_proc.returncode, 0, ok_proc.stderr)
        self.assertEqual(ok_proc.stdout, "hi:a 'b' $HOME\n")

        rc42_cmd = wrap_ssh_command(
            "macbook",
            [sys.executable, "-c", "import sys; sys.exit(42)"],
            workdir=str(self.task_dir),
            env={},
            env_path=str(fake_bin),
            timeout_sec=10,
        )
        rc42_proc = subprocess.run(
            ["/bin/sh", "-c", rc42_cmd[-1]],
            env=only_py_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(rc42_proc.returncode, 42)

        # 3. Exceeding timeout_sec kills the child process group with SIGTERM and exits 124
        child_pid_file = self.tmp_dir / "grandchild.pid"
        sleeper_code = (
            "import pathlib, subprocess, sys, time; "
            "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            f"pathlib.Path({str(child_pid_file)!r}).write_text(str(c.pid), encoding='utf-8'); "
            "time.sleep(30)"
        )
        to_cmd = wrap_ssh_command(
            "macbook",
            [sys.executable, "-c", sleeper_code],
            workdir=str(self.task_dir),
            env={},
            env_path=str(fake_bin),
            timeout_sec=1,
        )
        t0 = time.monotonic()
        to_proc = subprocess.run(
            ["/bin/sh", "-c", to_cmd[-1]],
            env=only_py_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        elapsed = time.monotonic() - t0
        self.assertEqual(to_proc.returncode, 124, to_proc.stderr)
        self.assertLess(elapsed, 6.0)
        if child_pid_file.is_file():
            gc_pid = int(child_pid_file.read_text(encoding="utf-8").strip())
            try:
                # Give kernel brief moment to finalize process-group SIGTERM
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline and is_pid_alive(gc_pid):
                    time.sleep(0.05)
                self.assertFalse(is_pid_alive(gc_pid), "Grandchild in process group must be terminated")
            finally:
                if is_pid_alive(gc_pid):
                    terminate_process_group(gc_pid, gc_pid, grace_sec=0.5)

        # 4. SIGTERM-ignoring process escalates to SIGKILL and exits 137
        from mao.adapters import _REMOTE_PYTHON_TIMEOUT_SCRIPT

        ign_proc = subprocess.run(
            [
                sys.executable,
                "-c",
                _REMOTE_PYTHON_TIMEOUT_SCRIPT,
                "0.4",
                "0.4",
                sys.executable,
                "-c",
                "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(ign_proc.returncode, 137, ign_proc.stderr)

        # 5. When timeout, gtimeout, AND python3 are all absent, logs a clear warning and still runs
        empty_bin = self.tmp_dir / "no-timeout-tools-bin"
        empty_bin.mkdir(parents=True, exist_ok=True)
        stub = empty_bin / "stub-agent"
        stub.write_text("#!/bin/sh\nprintf 'ran-without-timeout\\n'\n", encoding="utf-8")
        stub.chmod(stub.stat().st_mode | stat.S_IXUSR)

        warn_cmd = wrap_ssh_command(
            "macbook",
            [str(stub)],
            workdir=str(self.task_dir),
            env={},
            env_path=str(empty_bin),
            timeout_sec=10,
        )
        warn_proc = subprocess.run(
            ["/bin/sh", "-c", warn_cmd[-1]],
            env={"PATH": str(empty_bin)},
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(warn_proc.returncode, 0, warn_proc.stderr)
        self.assertEqual(warn_proc.stdout, "ran-without-timeout\n")
        self.assertIn("without remote timeout", warn_proc.stderr)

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

        # Opting in permits shell-embedded flag and records skip_permissions=True
        spec_opt_in = render_launch_spec(
            adapter="generic",
            command_template=["/bin/sh", "-c", "claude --dangerously-skip-permissions {brief}"],
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertTrue(spec_opt_in.skip_permissions)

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

    def test_a05_agy_bypass_permissions_with_opt_in_and_claude_interactive_help(self) -> None:
        # bypassPermissions without opt-in remains SafetyError
        with self.assertRaises(SafetyError):
            render_launch_spec(
                adapter="agy",
                permission_mode="bypassPermissions",
                dangerously_skip_permissions=False,
                **self._base_kwargs(),
            )

        # bypassPermissions WITH opt-in succeeds cleanly, mapping --mode to accept-edits
        spec = render_launch_spec(
            adapter="agy",
            permission_mode="bypassPermissions",
            dangerously_skip_permissions=True,
            **self._base_kwargs(),
        )
        self.assertTrue(spec.skip_permissions)
        self.assertEqual(spec.permission_mode, "accept-edits")
        self.assertEqual(_flag_value(spec.exec_command, "--mode"), "accept-edits")
        self.assertIn("--dangerously-skip-permissions", spec.exec_command)
        self.assertNotIn("--sandbox", spec.exec_command)

        # Other invalid modes are still rejected with ValidationError even when opted in
        with self.assertRaises(ValidationError):
            render_launch_spec(
                adapter="agy",
                permission_mode="unknownMode",
                dangerously_skip_permissions=True,
                **self._base_kwargs(),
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
