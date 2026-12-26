"""Agent launch command templates, safety enforcement, and SSH wrapping for mao."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import shlex
import sys
from typing import Any, Mapping, Sequence

from mao.errors import ConflictError, SafetyError, ValidationError
from mao.models import ADAPTER_NAMES, DEFAULT_TIMEOUT_SEC, normalize_system_alias, validate_safe_id
from mao.outcome import canonical_json, declaration_path, digest

_DEMO_SCRIPT = '''\
import json
import os
from pathlib import Path

result = Path(os.environ["MAO_RESULT_FILE"])
with result.open("x", encoding="utf-8") as f:
    f.write("# MAO demo result\\n\\nThe local worker completed the offline demo.\\n")
receipt = {
    "dispatch_id": os.environ["MAO_DISPATCH_ID"],
    "launch_token": os.environ["MAO_LAUNCH_TOKEN"],
    "outcome": "succeeded",
    "summary": "Completed the offline MAO demo.",
    "files_changed": [result.name],
    "remaining_work": "",
}
with Path(os.environ["MAO_RECEIPT_FILE"]).open("x", encoding="utf-8") as f:
    json.dump(receipt, f)
outcome = {
    "dispatch_id": receipt["dispatch_id"], "launch_token": receipt["launch_token"],
    "completion": "complete", "declaration": {"items": [{"id": "report", "ref": result.name}]},
}
with result.with_name(receipt["dispatch_id"] + ".outcome.json").open("x", encoding="utf-8") as f:
    json.dump(outcome, f)
'''


DEFAULT_CLAUDE_PERMISSION_MODE = "dontAsk"
SAFE_CLAUDE_PERMISSION_MODES = ("dontAsk", "plan", "acceptEdits", "auto")
ALL_CLAUDE_PERMISSION_MODES = (
    "dontAsk",
    "plan",
    "acceptEdits",
    "auto",
    "bypassPermissions",
)
DEFAULT_CLAUDE_ALLOWED_TOOLS = ("Read", "Glob", "Grep", "Edit", "Write")
DEFAULT_FORBIDDEN_CLAUDE_TOOLS = ("Bash", "AskUserQuestion", "NotebookEdit")
CLAUDE_EFFORTS = ("low", "medium", "high", "xhigh", "max")

DEFAULT_AGY_MODE = "accept-edits"
AGY_MODES = ("plan", "accept-edits", "auto")
AGY_EFFORTS = ("none", "low", "medium", "high", "xhigh", "max")

CODEX_SANDBOX_MODES = ("workspace-write", "read-only")
CODEX_EFFORTS = ("none", "minimal", "low", "medium", "high", "xhigh")
CODEX_FIXED_OPTIONS = (
    "--skip-git-repo-check", "--ignore-user-config", "--ignore-rules",
    "--disable", "hooks", "--disable", "plugins", "--disable", "apps",
    "-c", "project_root_markers=[]",
)
CODEX_EXEC_FLAGS = (
    ("--sandbox", "-s"), ("--cd", "-C"), ("--json",), ("--output-last-message", "-o"),
    ("--skip-git-repo-check",), ("--ignore-user-config",), ("--ignore-rules",),
    ("--disable",), ("--config", "-c"), ("--model", "-m"),
)

DEFAULT_REMOTE_PATH = (
    "/usr/local/bin:/opt/homebrew/bin:$HOME/.local/bin:/usr/bin:/bin"
)

_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SSH_HOST_RE = re.compile(r"^[A-Za-z0-9._@:\[\]-]+$")
_PLACEHOLDER_RE = re.compile(
    r"\{(brief|dispatch_id|launch_token|task_id|task_dir|result_file|receipt_file|prompt)\}"
)
_DOLLAR_NOT_HOME_RE = re.compile(r"\$(?!HOME(?![A-Za-z0-9_]))")
_SKIP_PERMISSIONS_FLAG_RE = re.compile(
    r"(?<![A-Za-z0-9_-])--dangerously-skip-permissions(?![A-Za-z0-9_-])"
)
_TILDE_USER_RE = re.compile(r"^~([A-Za-z0-9._-]+)(?:/(.*))?$")
_REMOTE_TILDE_ENV_KEYS = frozenset(
    {
        "MAO_TASK_DIR",
        "MAO_BRIEF_PATH",
        "MAO_RECEIPT_FILE",
        "MAO_RESULT_FILE",
    }
)

_REMOTE_PATH_CHECK = """\
import os, sys
seen = set()
for path in sys.argv[1:]:
    keys = [os.path.realpath(path)]
    try:
        info = os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        pass
    else:
        keys.append((info.st_dev, info.st_ino))
    if seen.intersection(keys):
        sys.stderr.write("[mao ssh] launch path collision: " + repr(path) + "\\n")
        sys.exit(126)
    seen.update(keys)
"""

# Zero-dependency POSIX process-group timeout fallback for remote hosts lacking
# GNU timeout / Homebrew gtimeout (e.g., stock macOS). Contains no single quotes
# so shlex.quote() wraps it cleanly for sh/dash/bash/zsh.
_REMOTE_PYTHON_TIMEOUT_SCRIPT = (
    "import os, signal, subprocess, sys, time\n"
    "t, k, cmd = float(sys.argv[1]), float(sys.argv[2]), sys.argv[3:]\n"
    "try:\n"
    "    p = subprocess.Popen(cmd, start_new_session=True)\n"
    "except FileNotFoundError as e:\n"
    "    sys.stderr.write(f\"{e}\\n\")\n"
    "    sys.exit(127)\n"
    "except OSError as e:\n"
    "    sys.stderr.write(f\"{e}\\n\")\n"
    "    sys.exit(126)\n"
    "pgid = p.pid\n"
    "def killpg(sig):\n"
    "    try:\n"
    "        os.killpg(pgid, sig)\n"
    "    except OSError:\n"
    "        try:\n"
    "            p.send_signal(sig)\n"
    "        except OSError:\n"
    "            pass\n"
    "def pg_alive():\n"
    "    if p.poll() is None:\n"
    "        return True\n"
    "    try:\n"
    "        os.killpg(pgid, 0)\n"
    "        eperm = False\n"
    "    except ProcessLookupError:\n"
    "        return False\n"
    "    except PermissionError:\n"
    "        eperm = True\n"
    "    except OSError:\n"
    "        return False\n"
    "    if os.path.isdir(\"/proc\"):\n"
    "        try:\n"
    "            names = os.listdir(\"/proc\")\n"
    "        except OSError:\n"
    "            return not eperm\n"
    "        for name in names:\n"
    "            if not name.isdigit():\n"
    "                continue\n"
    "            try:\n"
    "                with open(f\"/proc/{name}/stat\", \"r\", encoding=\"utf-8\", errors=\"replace\") as fh:\n"
    "                    s = fh.read()\n"
    "            except OSError:\n"
    "                continue\n"
    "            rp = s.rfind(\")\")\n"
    "            if rp == -1:\n"
    "                continue\n"
    "            f = s[rp + 1:].split()\n"
    "            if len(f) >= 3 and f[0] not in (\"Z\", \"X\", \"x\") and f[2] == str(pgid):\n"
    "                return True\n"
    "        return False\n"
    "    ps_bin = \"/bin/ps\" if os.path.isfile(\"/bin/ps\") else \"ps\"\n"
    "    ps_cmd = [ps_bin, \"-g\", str(pgid), \"-o\", \"pid=,pgid=,stat=\"] if sys.platform == \"darwin\" else [ps_bin, \"-eo\", \"pid=,pgid=,stat=\"]\n"
    "    try:\n"
    "        r = subprocess.run(ps_cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=2.0)\n"
    "    except (OSError, subprocess.SubprocessError):\n"
    "        return not eperm\n"
    "    if r.returncode == 0:\n"
    "        for ln in r.stdout.splitlines():\n"
    "            pts = ln.split()\n"
    "            if len(pts) >= 3 and pts[1] == str(pgid) and pts[2] and pts[2][0] not in (\"Z\", \"X\", \"x\"):\n"
    "                return True\n"
    "        return False\n"
    "    try:\n"
    "        os.killpg(pgid, 0)\n"
    "    except ProcessLookupError:\n"
    "        return False\n"
    "    except OSError:\n"
    "        pass\n"
    "    if r.returncode == 1 and not r.stderr.strip():\n"
    "        return False\n"
    "    return not eperm\n"
    "def stop_pg(sig, grace):\n"
    "    killpg(sig)\n"
    "    dl = time.monotonic() + max(0.0, grace)\n"
    "    while time.monotonic() < dl:\n"
    "        if not pg_alive():\n"
    "            return False\n"
    "        time.sleep(min(0.05, max(0.01, dl - time.monotonic())))\n"
    "    if pg_alive():\n"
    "        killpg(signal.SIGKILL)\n"
    "        kdl = time.monotonic() + 2.0\n"
    "        while time.monotonic() < kdl and pg_alive():\n"
    "            time.sleep(0.05)\n"
    "        if p.poll() is None:\n"
    "            try:\n"
    "                p.wait(timeout=0.5)\n"
    "            except subprocess.TimeoutExpired:\n"
    "                pass\n"
    "        return True\n"
    "    return False\n"
    "stopping = False\n"
    "def fwd(signum, _frame):\n"
    "    global stopping\n"
    "    if stopping:\n"
    "        return\n"
    "    stopping = True\n"
    "    stop_pg(signum, k)\n"
    "    sys.exit(128 + signum)\n"
    "for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):\n"
    "    signal.signal(s, fwd)\n"
    "try:\n"
    "    rc = p.wait(timeout=t)\n"
    "except subprocess.TimeoutExpired:\n"
    "    stopping = True\n"
    "    escalated = stop_pg(signal.SIGTERM, k)\n"
    "    sys.exit(137 if escalated else 124)\n"
    "sys.exit(128 - rc if rc < 0 else rc)\n"
)


@dataclass(frozen=True)
class AdapterDescriptor:
    launch_owner: str
    transport: str
    output_protocol: str
    sandbox: str
    cancel: str
    liveness: str
    capabilities: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return dict(asdict(self), capabilities=list(self.capabilities))


def describe_adapter(
    adapter: str, *, host: str = "local", codex_sandbox: str = "workspace-write",
    permission_mode: str | None = None, skip_permissions: bool = False,
    allow_interactive_tools: bool = False,
) -> AdapterDescriptor:
    if adapter not in ADAPTER_NAMES:
        raise ValidationError(f"Unsupported adapter {adapter!r}")
    remote = host != "local"
    if adapter == "codex" and remote:
        raise ValidationError("The Codex adapter requires local argv transport")
    if adapter == "codex" and codex_sandbox not in CODEX_SANDBOX_MODES:
        raise SafetyError(f"Unsupported Codex sandbox {codex_sandbox!r}")
    sandbox = {
        "claude": f"claude:{permission_mode or DEFAULT_CLAUDE_PERMISSION_MODE}",
        "agy": "agy:sandboxed" if not allow_interactive_tools else "agy:unsandboxed",
        "codex": codex_sandbox,
        "generic": "caller-controlled",
    }[adapter]
    capabilities = ("one-v1",)
    if adapter == "codex":
        access = "read" if codex_sandbox == "read-only" else "write"
        capabilities += ("outcome-v2", f"workspace-{access}", "effects")
    elif adapter in ("claude", "agy") and not remote and not skip_permissions and not allow_interactive_tools:
        if permission_mode != "plan":
            capabilities += ("outcome-v2", "workspace-write", "effects")
    elif adapter == "generic" and not remote and not skip_permissions:
        capabilities += ("outcome-v2", "unowned-launch")
    return AdapterDescriptor(
        launch_owner="unowned_launch" if adapter == "generic" else "mao",
        transport="ssh" if remote else "local-argv",
        output_protocol="jsonl+last-message" if adapter == "codex" else "log+receipt",
        sandbox="bypassed" if skip_permissions else sandbox,
        cancel="ssh-timeout" if remote else "process-group",
        liveness="ssh-client" if remote else "pid+process-group",
        capabilities=capabilities,
    )


def validate_launch_requirements(descriptor: AdapterDescriptor, task_spec: dict[str, Any]) -> None:
    if "outcome-v2" not in descriptor.capabilities:
        raise ValidationError("Adapter configuration does not support outcome-v2")
    access = task_spec["workspace"]["access"]
    if task_spec["effects"] and "effects" not in descriptor.capabilities:
        raise ValidationError("Adapter configuration does not support TaskSpec effects")
    if descriptor.launch_owner == "unowned_launch":
        if access == "write":
            raise SafetyError("unowned_launch cannot start a write-access outcome-v2 workspace")
    elif f"workspace-{access}" not in descriptor.capabilities:
        raise ValidationError(f"Adapter configuration does not support TaskSpec workspace access {access!r}")


@dataclass(frozen=True)
class LaunchSpec:
    """Fully rendered, safety-checked launch specification for a headless worker."""

    adapter: str
    host: str
    workdir: str
    _inner_command: tuple[str, ...]
    _exec_command: tuple[str, ...]
    _env: tuple[tuple[str, str], ...]
    permission_mode: str | None
    _allowed_tools: tuple[str, ...]
    _disallowed_tools: tuple[str, ...]
    skip_permissions: bool
    prompt: str
    receipt_file: str
    result_file: str | None
    log_file: str
    manifest_file: str
    last_message_file: str | None
    descriptor: AdapterDescriptor
    approval_policy: str | None
    timeout_sec: int
    stall_timeout_sec: int | None
    protocol: str
    outcome_binding_hash: str | None
    _worktree_json: str | None
    prompt_prefix: str | None = None
    launch_token: str | None = None

    @property
    def inner_command(self) -> list[str]:
        return list(self._inner_command)

    @property
    def exec_command(self) -> list[str]:
        return list(self._exec_command)

    @property
    def env(self) -> dict[str, str]:
        return dict(self._env)

    @property
    def allowed_tools(self) -> list[str]:
        return list(self._allowed_tools)

    @property
    def disallowed_tools(self) -> list[str]:
        return list(self._disallowed_tools)

    def _payload(self) -> dict[str, Any]:
        return {
            "version": 1,
            "dispatch_id": self.env["MAO_DISPATCH_ID"],
            "worker_id": f"wrk-{self.env['MAO_DISPATCH_ID']}",
            "task_id": self.env["MAO_TASK_ID"],
            "run_id": self.env["MAO_RUN_ID"],
            "adapter": self.adapter,
            "host": self.host,
            "workdir": self.workdir,
            "inner_command": list(self.inner_command),
            "exec_command": list(self.exec_command),
            "env": dict(self.env),
            "permission_mode": self.permission_mode,
            "allowed_tools": list(self.allowed_tools),
            "disallowed_tools": list(self.disallowed_tools),
            "skip_permissions": self.skip_permissions,
            "prompt": self.prompt,
            "prompt_prefix": self.prompt_prefix,
            "receipt_file": self.receipt_file,
            "launch_token": self.launch_token,
            "result_file": self.result_file,
            "log_file": self.log_file,
            "manifest_file": self.manifest_file,
            "last_message_file": self.last_message_file,
            "descriptor": self.descriptor.to_dict(),
            "approval_policy": self.approval_policy,
            "timeout_sec": self.timeout_sec,
            "stall_timeout_sec": self.stall_timeout_sec,
            "protocol": self.protocol,
            "outcome_binding_hash": self.outcome_binding_hash,
            "worktree": json.loads(self._worktree_json) if self._worktree_json else None,
        }

    def to_dict(self) -> dict[str, Any]:
        payload = self._payload()
        return dict(payload, launch_spec_hash=digest(payload))


def _require_non_empty(value: str | None, field_name: str) -> str:
    if value is None or not str(value).strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    text = str(value)
    if "\x00" in text:
        raise ValidationError(f"{field_name} must not contain NUL bytes")
    return text


def _validate_binary(binary: str) -> str:
    cleaned = _require_non_empty(binary, "binary").strip()
    if any(ch in cleaned for ch in ("\n", "\r", "\x00")):
        raise ValidationError("binary path must not contain control characters")
    return cleaned


def _normalize_tools(tools: Sequence[str] | None) -> list[str]:
    if not tools:
        return []
    result: list[str] = []
    seen: set[str] = set()
    for raw in tools:
        if not isinstance(raw, str):
            raise ValidationError("Tool names must be strings")
        if "\x00" in raw or "\n" in raw or "\r" in raw:
            raise ValidationError(f"Invalid characters in tool name: {raw!r}")
        for part in raw.split(","):
            name = part.strip()
            if name and name not in seen:
                seen.add(name)
                result.append(name)
    return result


def _tool_granted(tool: str, allowed_tools: Sequence[str]) -> bool:
    prefix = f"{tool}("
    return any(item == tool or item.startswith(prefix) for item in allowed_tools)


def validate_ssh_host(host: str) -> str:
    """Validate that an SSH host alias/target is safe against option injection."""
    if not host or not isinstance(host, str) or not host.strip():
        raise ValidationError("host must be a non-empty string")
    if host != host.strip():
        raise SafetyError(
            "SSH host must not contain leading or trailing whitespace",
            details={"host": host},
        )
    if host.startswith("-"):
        raise SafetyError(
            f"Unsafe SSH host {host!r}: host must not start with '-' (option injection rejected)",
            details={"host": host},
        )
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in host):
        raise SafetyError(
            f"Unsafe SSH host {host!r}: whitespace and control characters are forbidden",
            details={"host": host},
        )
    if not _SSH_HOST_RE.fullmatch(host):
        raise SafetyError(
            f"Unsafe SSH host {host!r}: contains disallowed characters",
            details={"host": host},
        )
    return host


def _format_remote_path(env_path: str) -> str:
    """Quote a PATH specification for remote POSIX sh while permitting $HOME expansion."""
    if any(ch in env_path for ch in ("\n", "\r", "\x00")):
        raise ValidationError("env_path must not contain control characters")
    escaped = (
        env_path.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("`", "\\`")
    )
    escaped = _DOLLAR_NOT_HOME_RE.sub(r"\\$", escaped)
    return f'"{escaped}${{PATH:+:$PATH}}"'


def _normalize_prompt_prefix(prompt_prefix: str | None) -> str | None:
    if prompt_prefix is None:
        return None
    if not isinstance(prompt_prefix, str):
        raise ValidationError("prompt_prefix must be a string")
    if "\x00" in prompt_prefix:
        raise ValidationError("prompt_prefix must not contain NUL bytes")
    cleaned = prompt_prefix.strip()
    if not cleaned:
        raise ValidationError("prompt_prefix must be a non-empty string when provided")
    return cleaned


def build_worker_prompt(
    brief_path: str,
    dispatch_id: str,
    *,
    task_id: str,
    task_dir: str,
    result_file: str | None = None,
    retry_of: str | None = None,
    change_summary: str = "",
    receipt_file: str | None = None,
    open_gates: Sequence[dict[str, Any]] | None = None,
    prompt_prefix: str | None = None,
    launch_token: str | None = None,
    read_only: bool = False,
    protocol: str = "one-v1",
    outcome_file: str | None = None,
) -> str:
    """Build the standardized headless worker prompt enforcing brief-first and receipt rules."""
    brief_str = _require_non_empty(brief_path, "brief_path")
    dispatch_str = validate_safe_id(dispatch_id, "dispatch_id")
    task_str = _require_non_empty(task_id, "task_id")
    task_dir_str = _require_non_empty(task_dir, "task_dir")
    prefix_clean = _normalize_prompt_prefix(prompt_prefix)
    token_clean = (
        _require_non_empty(launch_token, "launch_token").strip()
        if launch_token is not None
        else None
    )

    effective_receipt = receipt_file or str(Path(task_dir_str) / f"{dispatch_str}.receipt.json")

    lines: list[str] = [
        f"Read the task brief at {brief_str} first before taking any action.",
        "",
        "Dispatch Metadata:",
        f"- Dispatch ID: {dispatch_str}",
        f"- Task ID: {task_str}",
        f"- Task Directory: {task_dir_str}",
    ]
    if token_clean:
        lines.append(f"- Launch Token: {token_clean}")

    if result_file and not read_only:
        lines.append(f"- Deliverable / Result File: {result_file}")

    if retry_of:
        lines.extend(
            [
                "",
                f"Retry Context: This dispatch is a retry of prior dispatch '{retry_of}'.",
                f"- What changed: {change_summary.strip() if change_summary and change_summary.strip() else 'See updated brief.'}",
                f"- Reuse {task_dir_str} and any existing partial output on disk; do not redo finished work.",
            ]
        )

    target_deliverable = result_file or "the deliverable path specified in the brief"
    lines.extend(
        [
            "",
            "Execution Requirements:",
            ("1. Summarize the findings and remaining work in your final message." if read_only else
                f"1. Skeleton-first incremental writing: write the full section outline to "
                f"{target_deliverable} immediately, then fill and save one section at a time "
                f"so partial progress is always persisted on disk."
            ),
            (
                "2. Decision gates: do not guess across decision gates (spending, sending, "
                "deleting, widening permissions, or choosing between materially different "
                "directions). Stop and escalate rather than proceeding past an unresolved gate."
            ),
        ]
    )

    if open_gates:
        lines.append("   Active decision gates for this task:")
        for gate in open_gates:
            gid = gate.get("gate_id", "unknown")
            cat = gate.get("category", "other")
            q = gate.get("question", "")
            lines.append(f"   - [{gid}] ({cat}): {q}")

    if protocol == "outcome-v2":
        lines.extend([
            "   Send the coordinator proposed effect IDs and idempotency keys for approval before execution. "
            "Report any direct external write with its effect ID so the coordinator can record it:",
            f"     mao effect event {dispatch_str} --effect <effect-id> --state unmediated",
        ])
        if read_only:
            lines.append("   Include the outcome items and actual completion in your final message for coordinator declaration.")
        else:
            lines.extend([
                f"3. Write the token-bound completion receipt to {effective_receipt} as JSON, exactly "
                "in this shape (remaining_work is a string, never a list):",
                '   {"dispatch_id": "' + dispatch_str + '", "launch_token": "<launch token above>", '
                '"outcome": "succeeded", "summary": "<what was done>", '
                '"files_changed": ["<relative/path>"], "remaining_work": ""}',
                '   outcome is "succeeded" or "failed"; summary and remaining_work are strings; '
                "files_changed is a list of path strings.",
                f"4. Write the separate outcome declaration to {outcome_file or declaration_path(task_dir_str, dispatch_str)} "
                "as JSON, exactly in this shape:",
                '   {"dispatch_id": "' + dispatch_str + '", "launch_token": "<launch token above>", '
                '"completion": "complete", "declaration": {"summary": "<what was delivered>", '
                '"items": [{"id": "deliverable", '
                '"ref": "<relative/path/to/deliverable>"}]}}',
                '   completion is one of "complete", "no_op", "partial", "failed", "unknown". '
                "Each declaration item names a required outcome id from the TaskSpec (replace "
                "\"deliverable\" above); the deliverable path goes in "
                '"ref" (a relative path, never absolute or containing ".."), not "path". '
                "declaration.summary and declaration.remaining_work are optional, but when present "
                "must be non-empty strings (omit remaining_work when nothing remains).",
                "   The coordinator ingests the files and reviews the outcome.",
            ])

    lines.extend(
        [] if read_only or protocol == "outcome-v2" else
        [
            (
                "3. Completion receipt (mandatory on both success and failure when possible): "
                "absence of a receipt leaves this dispatch marked unverified, never assumed successful."
            ),
            (
                f"   Record the receipt via CLI:\n"
                f"     mao receipt record --dispatch {dispatch_str} "
                f"--outcome succeeded|failed --summary \"<concise summary>\" "
                f"--files-changed \"<comma-separated paths>\" --remaining \"<remaining work>\""
            ),
            (
                f"   OR write a JSON receipt file to {effective_receipt} with keys: "
                f"dispatch_id (\"{dispatch_str}\"), "
                + (f"launch_token (\"{token_clean}\"), " if token_clean else "")
                + "outcome (\"succeeded\" or \"failed\"), "
                "summary (string), files_changed (list of strings), remaining_work (string)."
            ),
            (
                f"4. Progress & questions (optional): record passive progress without inbox spam via "
                f"`mao dispatch note {dispatch_str} --note \"<concise status>\"`, or ask the "
                f"coordinator a blocking question via `mao msg ask --question \"<question>\"`."
            ),
        ]
    )

    body = "\n".join(lines)
    if prefix_clean is not None:
        if "\n" in prefix_clean:
            return f"{prefix_clean}\n\n{body}"
        return f"{prefix_clean} {body}"
    return body


def _quote_remote_path_expr(path: str) -> str:
    """Quote a remote POSIX path while safely allowing remote-side '~' expansion."""
    if path == "~":
        return '"$HOME"'
    if path.startswith("~/"):
        rest = path[2:]
        return f'"$HOME"/{shlex.quote(rest)}' if rest else '"$HOME"'
    match = _TILDE_USER_RE.fullmatch(path)
    if match is not None:
        user, rest = match.group(1), match.group(2)
        if rest:
            return f"~{user}/{shlex.quote(rest)}"
        return f"~{user}"
    return shlex.quote(path)


def wrap_ssh_command(
    host: str,
    command: Sequence[str],
    *,
    workdir: str,
    env: Mapping[str, str],
    env_path: str | None = None,
    timeout_sec: int | None = None,
    generic_outputs: Sequence[str] = (),
) -> list[str]:
    """Wrap a command in a non-interactive, injection-safe SSH invocation."""
    safe_host = validate_ssh_host(host)
    if not command:
        raise ValidationError("command must be a non-empty sequence of arguments")
    safe_workdir = _require_non_empty(workdir, "workdir")
    if timeout_sec is not None and timeout_sec <= 0:
        raise ValidationError("timeout_sec must be positive when provided")

    effective_path = env_path if env_path is not None and env_path.strip() else DEFAULT_REMOTE_PATH
    script_parts: list[str] = [f"export PATH={_format_remote_path(effective_path)}"]

    for key in sorted(env):
        if not _ENV_KEY_RE.fullmatch(key):
            raise ValidationError(f"Invalid environment variable name: {key!r}")
        val = str(env[key])
        if "\x00" in val:
            raise ValidationError(f"Environment variable {key!r} must not contain NUL bytes")
        if key in _REMOTE_TILDE_ENV_KEYS and val.startswith("~"):
            script_parts.append(f"export {key}={_quote_remote_path_expr(val)}")
        else:
            script_parts.append(f"export {key}={shlex.quote(val)}")

    script_parts.append(f"cd {_quote_remote_path_expr(safe_workdir)} || exit 126")
    path_keys = ("MAO_BRIEF_PATH", "MAO_RECEIPT_FILE", "MAO_RESULT_FILE")
    paths = [f'"${key}"' for key in path_keys if env.get(key)]
    paths.extend(shlex.quote(path) for path in generic_outputs)
    if len(paths) > 1:
        # GNU realpath is an alternative for minimal remote hosts without Python.
        # Its -m option resolves aliases even when the output has yet to be created.
        fallback_checks = []
        for index, path in enumerate(paths):
            fallback_checks.append(f'p{index}=$(realpath -m -- {path}) || exit 126')
            for previous in range(index):
                fallback_checks.append(
                    f'if [ "$p{index}" = "$p{previous}" ] || [ {path} -ef {paths[previous]} ]; then '
                    "printf '%s\\n' '[mao ssh] launch path collision' >&2; exit 126; fi"
                )
        fallback = "; ".join(fallback_checks)
        script_parts.append(
            "if command -v python3 >/dev/null 2>&1; then "
            f"python3 -I -c {shlex.quote(_REMOTE_PATH_CHECK)} {' '.join(paths)} || exit 126; "
            f"elif command -v realpath >/dev/null 2>&1; then {fallback}; "
            "else printf '%s\\n' '[mao ssh] cannot resolve launch paths without python3 or realpath' >&2; "
            "exit 126; fi"
        )
    if "MAO_RECEIPT_FILE" in env:
        script_parts.append(
            'if [ -e "$MAO_RECEIPT_FILE" ] || [ -L "$MAO_RECEIPT_FILE" ]; then '
            "printf '%s\\n' \"[mao ssh] refused pre-existing receipt file: $MAO_RECEIPT_FILE\" >&2; "
            "exit 126; fi"
        )

    quoted_cmd = " ".join(shlex.quote(str(arg)) for arg in command)
    if timeout_sec is not None:
        t_sec = int(timeout_sec)
        py_helper = shlex.quote(_REMOTE_PYTHON_TIMEOUT_SCRIPT)
        no_timeout_warn = shlex.quote(
            "[mao ssh] warning: neither timeout, gtimeout, nor python3 found on remote host; "
            "running without remote timeout enforcement.\n"
        )
        script_parts.append(
            f"if command -v timeout >/dev/null 2>&1; then exec timeout -k 5 {t_sec} {quoted_cmd}; "
            f"elif command -v gtimeout >/dev/null 2>&1; then exec gtimeout -k 5 {t_sec} {quoted_cmd}; "
            f"elif command -v python3 >/dev/null 2>&1; then exec python3 -c {py_helper} {t_sec} 5 {quoted_cmd}; "
            f"else printf '%s' {no_timeout_warn} >&2; exec {quoted_cmd}; fi"
        )
    else:
        script_parts.append(f"exec {quoted_cmd}")

    remote_script = "; ".join(script_parts)
    return [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=15",
        "--",
        safe_host,
        remote_script,
    ]


def _build_claude_command(
    *,
    binary: str | None,
    prompt: str,
    task_dir: str,
    model: str | None,
    effort: str | None,
    permission_mode: str | None,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    allow_interactive_tools: bool,
    dangerously_skip_permissions: bool,
) -> tuple[list[str], str, list[str], list[str], bool]:
    exe = _validate_binary(binary or "claude")

    if effort is not None and effort not in CLAUDE_EFFORTS:
        raise ValidationError(
            f"Invalid claude effort {effort!r}; expected one of {', '.join(CLAUDE_EFFORTS)}",
            details={"effort": effort, "allowed": list(CLAUDE_EFFORTS)},
        )

    if permission_mode == "bypassPermissions" and not dangerously_skip_permissions:
        raise SafetyError(
            "permission_mode='bypassPermissions' is forbidden without explicit dangerously_skip_permissions=True",
            details={"permission_mode": permission_mode},
        )

    if permission_mode is not None and permission_mode not in ALL_CLAUDE_PERMISSION_MODES:
        raise ValidationError(
            f"Invalid claude permission_mode {permission_mode!r}; expected one of {', '.join(ALL_CLAUDE_PERMISSION_MODES)}",
            details={"permission_mode": permission_mode, "allowed": list(ALL_CLAUDE_PERMISSION_MODES)},
        )

    explicit_allowed = _normalize_tools(allowed_tools) if allowed_tools is not None else None
    explicit_disallowed = _normalize_tools(disallowed_tools) if disallowed_tools is not None else []

    if dangerously_skip_permissions:
        effective_mode = permission_mode or "bypassPermissions"
        effective_allowed = list(explicit_allowed) if explicit_allowed is not None else []
        effective_disallowed = [
            t for t in explicit_disallowed if not _tool_granted(t, effective_allowed)
        ]
    else:
        effective_mode = permission_mode or DEFAULT_CLAUDE_PERMISSION_MODE
        if effective_mode not in SAFE_CLAUDE_PERMISSION_MODES:
            raise SafetyError(
                f"Unsafe claude permission_mode {effective_mode!r}",
                details={"permission_mode": effective_mode},
            )
        if explicit_allowed is not None:
            effective_allowed = list(explicit_allowed)
        else:
            effective_allowed = [
                t for t in DEFAULT_CLAUDE_ALLOWED_TOOLS if t not in explicit_disallowed
            ]

        effective_disallowed = list(explicit_disallowed)
        if not allow_interactive_tools:
            for forbidden in DEFAULT_FORBIDDEN_CLAUDE_TOOLS:
                if not _tool_granted(forbidden, effective_allowed) and forbidden not in effective_disallowed:
                    effective_disallowed.append(forbidden)

        if explicit_allowed is not None:
            effective_disallowed = [
                t for t in effective_disallowed if not _tool_granted(t, explicit_allowed)
            ]

    cmd: list[str] = [exe, "-p"]

    if dangerously_skip_permissions:
        if permission_mode is not None:
            cmd.extend(["--permission-mode", permission_mode])
        cmd.append("--dangerously-skip-permissions")
    else:
        cmd.extend(["--permission-mode", effective_mode])

    if effective_allowed:
        cmd.extend(["--allowedTools", ",".join(effective_allowed)])
    if effective_disallowed:
        cmd.extend(["--disallowedTools", ",".join(effective_disallowed)])
    if model:
        cmd.extend(["--model", _require_non_empty(model, "model").strip()])
    if effort:
        cmd.extend(["--effort", effort])
    if task_dir:
        cmd.extend(["--add-dir", task_dir])

    # Place boolean --no-session-persistence after any variadic options (--add-dir,
    # --allowedTools, --disallowedTools) so positional prompt is never absorbed.
    cmd.append("--no-session-persistence")
    cmd.append(prompt)

    return (
        cmd,
        effective_mode,
        effective_allowed,
        effective_disallowed,
        bool(dangerously_skip_permissions),
    )


def _build_agy_command(
    *,
    binary: str | None,
    prompt: str,
    task_dir: str,
    model: str | None,
    effort: str | None,
    permission_mode: str | None,
    allow_interactive_tools: bool,
    dangerously_skip_permissions: bool,
    timeout_sec: int,
) -> tuple[list[str], str, list[str], list[str], bool]:
    exe = _validate_binary(binary or "agy")

    if effort is not None and effort not in AGY_EFFORTS:
        raise ValidationError(
            f"Invalid agy effort {effort!r}; expected one of {', '.join(AGY_EFFORTS)}",
            details={"effort": effort, "allowed": list(AGY_EFFORTS)},
        )

    if permission_mode == "bypassPermissions":
        if not dangerously_skip_permissions:
            raise SafetyError(
                "permission_mode='bypassPermissions' is forbidden without explicit dangerously_skip_permissions=True",
                details={"permission_mode": permission_mode},
            )
        effective_mode = DEFAULT_AGY_MODE
    else:
        effective_mode = permission_mode or DEFAULT_AGY_MODE
    if effective_mode not in AGY_MODES:
        raise ValidationError(
            f"Invalid agy mode {effective_mode!r}; expected one of {', '.join(AGY_MODES)}",
            details={"mode": effective_mode, "allowed": list(AGY_MODES)},
        )

    cmd: list[str] = [exe, "--mode", effective_mode]

    if dangerously_skip_permissions:
        cmd.append("--dangerously-skip-permissions")
    elif not allow_interactive_tools:
        cmd.append("--sandbox")

    if model:
        cmd.extend(["--model", _require_non_empty(model, "model").strip()])
    if effort:
        cmd.extend(["--effort", effort])
    if timeout_sec > 0:
        cmd.extend(["--print-timeout", f"{int(timeout_sec)}s"])
    if task_dir:
        cmd.extend(["--add-dir", task_dir])

    cmd.extend(["-p", prompt])

    return cmd, effective_mode, [], [], bool(dangerously_skip_permissions)


def _build_generic_command(
    *,
    command_template: list[str] | None,
    brief_path: str,
    dispatch_id: str,
    task_id: str,
    task_dir: str,
    result_file: str | None,
    receipt_file: str,
    prompt: str,
    dangerously_skip_permissions: bool,
    launch_token: str | None = None,
) -> tuple[list[str], str | None, list[str], list[str], bool]:
    if not command_template or not isinstance(command_template, (list, tuple)):
        raise ValidationError(
            "generic adapter requires a non-empty command_template (pass via --cmd or after '--')"
        )

    replacements = {
        "brief": brief_path,
        "dispatch_id": dispatch_id,
        "launch_token": launch_token or "",
        "task_id": task_id,
        "task_dir": task_dir,
        "result_file": result_file or "",
        "receipt_file": receipt_file,
        "prompt": prompt,
    }

    rendered: list[str] = []
    has_skip_flag = False
    for idx, raw_token in enumerate(command_template):
        if not isinstance(raw_token, str):
            raise ValidationError(f"command_template[{idx}] must be a string")
        if "\x00" in raw_token:
            raise ValidationError(f"command_template[{idx}] must not contain NUL bytes")
        if idx == 0 and not raw_token.strip():
            raise ValidationError("command_template[0] (executable) must be non-empty")
        if _SKIP_PERMISSIONS_FLAG_RE.search(raw_token):
            if not dangerously_skip_permissions:
                raise SafetyError(
                    "command_template includes '--dangerously-skip-permissions' without explicit dangerously_skip_permissions=True"
                )
            has_skip_flag = True
        token = _PLACEHOLDER_RE.sub(lambda m: replacements[m.group(1)], raw_token)
        rendered.append(token)

    # Generic adapter never auto-injects --dangerously-skip-permissions; record True
    # only if the explicitly opted-in template actually contains the flag.
    return rendered, None, [], [], has_skip_flag


def _build_codex_command(
    *, binary: str | None, model: str | None, effort: str | None, sandbox: str,
    workdir: str, last_message_file: str, prompt: str, writable_roots: Sequence[str] = (),
) -> list[str]:
    exe = "codex" if binary is None else binary
    if (not isinstance(exe, str) or not exe or exe.startswith("-") or exe != exe.strip()
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in exe)):
        raise ValidationError("Codex binary must be a single executable name or path")
    if "/" in exe:
        exe = os.path.abspath(os.path.expanduser(exe))
    if model is not None and (
        not isinstance(model, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]*", model) is None
    ):
        raise ValidationError("Codex model must be a model identifier")
    if effort is not None and effort not in CODEX_EFFORTS:
        raise ValidationError(f"Codex effort must be one of {', '.join(CODEX_EFFORTS)}")

    project = json.dumps(workdir, ensure_ascii=False)
    cmd = [
        exe, "exec", "--sandbox", sandbox, "-C", workdir, "--json", "-o", last_message_file,
        "-c", 'approval_policy="never"', *CODEX_FIXED_OPTIONS,
        "-c", f"sandbox_workspace_write.writable_roots={json.dumps(list(writable_roots), ensure_ascii=False)}",
        "-c", "sandbox_workspace_write.network_access=false",
        "-c", f'projects.{project}.trust_level="untrusted"',
    ]
    if writable_roots:
        cmd.extend([
            "-c", "sandbox_workspace_write.exclude_slash_tmp=true",
            "-c", "sandbox_workspace_write.exclude_tmpdir_env_var=true",
        ])
    if model is not None:
        cmd.extend(["--model", model])
    if effort is not None:
        cmd.extend(["-c", f'model_reasoning_effort="{effort}"'])
    return [*cmd, "--", prompt]


_GENERIC_OUTPUT_FLAGS = frozenset((
    "-o", "--output", "--output-file", "--output-path", "--output-last-message",
))


def _generic_outputs(argv: Sequence[str]) -> list[tuple[str, str]]:
    paths = []
    for index, arg in enumerate(argv[1:], 1):
        if arg == "--":
            break
        name, equals, value = arg.partition("=")
        if name in _GENERIC_OUTPUT_FLAGS:
            value = value if equals else (argv[index + 1] if index + 1 < len(argv) else "")
        elif arg.startswith("-o") and len(arg) > 2:
            name, value = "-o", arg[2:]
        else:
            continue
        if value and value != "-" and not (value.startswith("-") and not equals):
            paths.append((name, value))
    return paths


def launch_paths(spec: Mapping[str, Any]) -> list[tuple[str, str, str]]:
    """Return (role, host, path) for each known launch sink."""
    host, workdir = spec["host"], spec["workdir"]
    paths = []
    for role in ("result", "receipt", "manifest", "last_message", "log", "brief"):
        path = spec["env"].get("MAO_BRIEF_PATH") if role == "brief" else spec.get(f"{role}_file")
        if path:
            path_host = "local" if role in ("log", "manifest") else host
            paths.append((role, path_host, path))
    if spec.get("protocol") == "outcome-v2" and host == "local":
        paths.append(("outcome", host, str(declaration_path(workdir, spec["dispatch_id"]))))
    if spec["adapter"] == "generic":
        for flag, value in _generic_outputs(spec["inner_command"]):
            if host == "local":
                path = os.path.join(workdir, value)
            else:
                path = value if value.startswith("~") else posixpath.join(workdir, value)
            paths.append((f"generic {flag}", host, path))
    return paths


def _path_identities(host: str, path: str) -> list[tuple[Any, ...]]:
    if host != "local":
        return [(host.lower(), posixpath.normpath(path))]
    identities: list[tuple[Any, ...]] = [(host, os.path.realpath(path))]
    try:
        info = os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        pass
    else:
        identities.append((host, info.st_dev, info.st_ino))
    return identities


def assert_distinct_launch_paths(
    paths: Sequence[tuple[str, str, str]], *, occupied: Sequence[tuple[str, str, str]] = (),
) -> None:
    seen = {
        identity: role
        for role, host, path in occupied
        for identity in _path_identities(host, path)
    }
    for role, host, path in paths:
        for identity in _path_identities(host, path):
            if identity in seen:
                raise SafetyError(
                    f"Launch path collision between {seen[identity]} and {role}: {path!r}",
                    details={"reason": "launch_path_collision", "roles": [seen[identity], role]},
                )
            seen[identity] = role


def render_launch_spec(
    *,
    adapter: str,
    brief_path: str,
    dispatch_id: str,
    task_id: str,
    run_id: str,
    task_dir: str,
    workdir: str,
    state_dir: str,
    host: str = "local",
    result_file: str | None = None,
    log_file: str | None = None,
    retry_of: str | None = None,
    change_summary: str = "",
    model: str | None = None,
    effort: str | None = None,
    permission_mode: str | None = None,
    sandbox: str | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    allow_interactive_tools: bool = False,
    dangerously_skip_permissions: bool = False,
    timeout_sec: int = DEFAULT_TIMEOUT_SEC,
    stall_timeout_sec: int | None = None,
    binary: str | None = None,
    command_template: list[str] | None = None,
    env_path: str | None = None,
    validate_brief_exists: bool = True,
    open_gates: Sequence[dict[str, Any]] | None = None,
    prompt_prefix: str | None = None,
    launch_token: str | None = None,
    protocol: str = "one-v1",
    outcome_binding_hash: str | None = None,
    worktree: dict[str, Any] | None = None,
    _offline_demo: bool = False,
) -> LaunchSpec:
    """Validate safety rules and render a complete local or SSH LaunchSpec."""
    if adapter not in ADAPTER_NAMES:
        raise ValidationError(
            f"Unsupported adapter {adapter!r}; expected one of {', '.join(ADAPTER_NAMES)}",
            details={"adapter": adapter, "allowed": list(ADAPTER_NAMES)},
        )

    brief_str = _require_non_empty(brief_path, "brief_path")
    dispatch_str = validate_safe_id(dispatch_id, "dispatch_id")
    task_str = _require_non_empty(task_id, "task_id")
    run_str = _require_non_empty(run_id, "run_id")
    task_dir_str = _require_non_empty(task_dir, "task_dir")
    workdir_str = _require_non_empty(workdir, "workdir")
    state_dir_str = _require_non_empty(state_dir, "state_dir")
    host_str = _require_non_empty(host, "host")
    if host_str == "local":
        brief_str, task_dir_str, workdir_str, state_dir_str = (
            normalize_system_alias(v) for v in (brief_str, task_dir_str, workdir_str, state_dir_str)
        )
        result_file = normalize_system_alias(result_file) if result_file else result_file
        log_file = normalize_system_alias(log_file) if log_file else log_file

    if not isinstance(timeout_sec, int) or isinstance(timeout_sec, bool) or timeout_sec <= 0:
        raise ValidationError("timeout_sec must be a positive integer", details={"timeout_sec": timeout_sec})

    if host_str != "local":
        host_str = validate_ssh_host(host_str)
    elif validate_brief_exists and not Path(brief_str).is_file():
        raise ValidationError(
            f"Task brief file not found on local host: {brief_str}",
            details={"brief_path": brief_str},
        )

    if _offline_demo and (
        adapter != "generic" or host_str != "local" or protocol != "outcome-v2"
        or command_template is not None or binary is not None or dangerously_skip_permissions
        or os.path.realpath(workdir_str) != os.path.realpath(task_dir_str)
        or Path(task_dir_str).resolve().parent != Path(state_dir_str).resolve() / "one"
        or result_file != str(Path(task_dir_str) / "result.md")
    ):
        raise SafetyError("Offline demo requires its fixed command and private task directory")

    control_dir = Path(state_dir_str).absolute() / "specs"
    manifest_file = str(control_dir / f"wrk-{dispatch_str}.json")
    last_message_file = str(control_dir / f"{dispatch_str}.last-message.md") if adapter == "codex" else None
    codex_sandbox = "workspace-write" if sandbox is None else sandbox
    if adapter == "codex":
        if host_str != "local":
            raise ValidationError("The Codex adapter requires local argv transport")
        if codex_sandbox not in CODEX_SANDBOX_MODES:
            raise SafetyError(f"Unsupported Codex sandbox {codex_sandbox!r}")
        if any(value is not None for value in (
            command_template, permission_mode, allowed_tools, disallowed_tools, env_path,
        )) or allow_interactive_tools or dangerously_skip_permissions:
            raise SafetyError("Codex accepts only typed launch options; command, tool and permission overrides are forbidden")
        workdir_str = os.path.realpath(workdir_str)
    elif sandbox is not None:
        raise ValidationError("--sandbox is supported by the Codex adapter")
    elif adapter != "generic" and command_template is not None:
        raise ValidationError("Command passthrough requires the generic adapter")
    private_protocol = protocol == "outcome-v2" and host_str == "local" and (
        _offline_demo or adapter in ("claude", "agy") or (adapter == "codex" and codex_sandbox == "workspace-write")
    )
    additional_dir = task_dir_str
    if private_protocol:
        state_root = Path(state_dir_str).resolve()
        protocol_parent = state_root / "protocols"
        workspace_root = Path(workdir_str).resolve()
        control_roots = ("protocols", "specs", "logs", "effect-locks", "effect-mock", "effect-command")
        if (state_root.is_relative_to(workspace_root)
                or workspace_root in (state_root / "one", Path("/tmp").resolve())
                or any(workspace_root.is_relative_to(state_root / name) for name in control_roots)):
            raise SafetyError("Choose an outcome-v2 workspace outside shared control and temporary directories")
        if protocol_parent.is_symlink():
            raise SafetyError(f"Refused symlinked protocol directory: {protocol_parent}")
        protocol_dir = protocol_parent / dispatch_str
        if os.path.lexists(protocol_dir):
            raise ConflictError(f"Refused pre-existing protocol directory: {protocol_dir}")
        additional_dir = str(protocol_dir)

    path_type = Path if host_str == "local" else PurePosixPath
    receipt_file = str(path_type(additional_dir) / f"{dispatch_str}.receipt.json")
    logs_dir = Path(task_dir_str) if host_str == "local" and not private_protocol else Path(state_dir_str) / "logs"
    effective_log = os.path.abspath(log_file or str(logs_dir / f"{dispatch_str}.log"))

    normalized_prefix = _normalize_prompt_prefix(prompt_prefix)
    token_clean = (
        _require_non_empty(launch_token, "launch_token").strip()
        if launch_token is not None
        else None
    )
    prompt = build_worker_prompt(
        brief_path=brief_str,
        dispatch_id=dispatch_str,
        task_id=task_str,
        task_dir=task_dir_str,
        result_file=result_file,
        retry_of=retry_of,
        change_summary=change_summary,
        receipt_file=receipt_file,
        open_gates=open_gates,
        prompt_prefix=normalized_prefix,
        launch_token=token_clean,
        protocol=protocol,
        outcome_file=str(declaration_path(workdir_str, dispatch_str)) if protocol == "outcome-v2" else None,
        read_only=(
            (adapter == "codex" and codex_sandbox == "read-only")
            or (adapter == "generic" and protocol == "outcome-v2" and not _offline_demo)
        ),
    )

    if adapter == "claude":
        (
            inner_command,
            eff_mode,
            eff_allowed,
            eff_disallowed,
            skip_perms,
        ) = _build_claude_command(
            binary=binary,
            prompt=prompt,
            task_dir=additional_dir,
            model=model,
            effort=effort,
            permission_mode=permission_mode,
            allowed_tools=allowed_tools,
            disallowed_tools=disallowed_tools,
            allow_interactive_tools=allow_interactive_tools,
            dangerously_skip_permissions=dangerously_skip_permissions,
        )
    elif adapter == "agy":
        (
            inner_command,
            eff_mode,
            eff_allowed,
            eff_disallowed,
            skip_perms,
        ) = _build_agy_command(
            binary=binary,
            prompt=prompt,
            task_dir=additional_dir,
            model=model,
            effort=effort,
            permission_mode=permission_mode,
            allow_interactive_tools=allow_interactive_tools,
            dangerously_skip_permissions=dangerously_skip_permissions,
            timeout_sec=timeout_sec,
        )
    elif adapter == "codex":
        assert last_message_file is not None
        inner_command = _build_codex_command(
            binary=binary, model=model, effort=effort, sandbox=codex_sandbox, workdir=workdir_str,
            last_message_file=last_message_file, prompt=prompt,
            writable_roots=(additional_dir,) if private_protocol else (),
        )
        eff_mode, eff_allowed, eff_disallowed, skip_perms = None, [], [], False
    elif _offline_demo:
        inner_command = [sys.executable, "-I", "-c", _DEMO_SCRIPT]
        eff_mode, eff_allowed, eff_disallowed, skip_perms = None, [], [], False
    else:
        (
            inner_command,
            eff_mode,
            eff_allowed,
            eff_disallowed,
            skip_perms,
        ) = _build_generic_command(
            command_template=command_template,
            brief_path=brief_str,
            dispatch_id=dispatch_str,
            task_id=task_str,
            task_dir=task_dir_str,
            result_file=result_file,
            receipt_file=receipt_file,
            prompt=prompt,
            dangerously_skip_permissions=dangerously_skip_permissions,
            launch_token=token_clean,
        )

    env: dict[str, str] = {
        "MAO_STATE_DIR": state_dir_str,
        "MAO_RUN_ID": run_str,
        "MAO_TASK_ID": task_str,
        "MAO_DISPATCH_ID": dispatch_str,
        "MAO_TASK_DIR": task_dir_str,
        "MAO_BRIEF_PATH": brief_str,
        "MAO_RECEIPT_FILE": receipt_file,
        "MAO_ADAPTER": adapter,
        "MAO_HOST": host_str,
    }
    if token_clean:
        env["MAO_LAUNCH_TOKEN"] = token_clean
    if result_file:
        env["MAO_RESULT_FILE"] = str(result_file)
    if retry_of:
        env["MAO_RETRY_OF"] = str(retry_of)

    if host_str == "local":
        exec_command = list(inner_command)
    else:
        exec_command = wrap_ssh_command(
            host_str,
            inner_command,
            workdir=workdir_str,
            env=env,
            env_path=env_path,
            timeout_sec=timeout_sec,
            generic_outputs=[path for _, path in _generic_outputs(inner_command)] if adapter == "generic" else (),
        )

    spec = LaunchSpec(
        adapter=adapter,
        host=host_str,
        workdir=workdir_str,
        _inner_command=tuple(inner_command),
        _exec_command=tuple(exec_command),
        _env=tuple(env.items()),
        permission_mode=eff_mode,
        _allowed_tools=tuple(eff_allowed),
        _disallowed_tools=tuple(eff_disallowed),
        skip_permissions=skip_perms,
        prompt=prompt,
        receipt_file=receipt_file,
        result_file=result_file,
        log_file=effective_log,
        manifest_file=manifest_file,
        last_message_file=last_message_file,
        descriptor=AdapterDescriptor(
            launch_owner="mao", transport="local-argv", output_protocol="log+receipt",
            sandbox="fixed-demo-fixture", cancel="process-group", liveness="pid+process-group",
            capabilities=("outcome-v2", "workspace-write"),
        ) if _offline_demo else describe_adapter(
            adapter, host=host_str, codex_sandbox=codex_sandbox, permission_mode=eff_mode,
            skip_permissions=skip_perms, allow_interactive_tools=allow_interactive_tools,
        ),
        approval_policy="never" if adapter == "codex" else None,
        timeout_sec=timeout_sec,
        stall_timeout_sec=stall_timeout_sec,
        protocol=protocol,
        outcome_binding_hash=outcome_binding_hash,
        _worktree_json=canonical_json(worktree) if worktree is not None else None,
        prompt_prefix=normalized_prefix,
        launch_token=token_clean,
    )
    assert_distinct_launch_paths(launch_paths(spec.to_dict()))
    if protocol == "outcome-v2" and "workspace-write" in spec.descriptor.capabilities and result_file:
        if not Path(result_file).resolve().is_relative_to(Path(workdir_str).resolve()):
            raise SafetyError("Outcome-v2 result path must be inside the writable workspace")
    return spec
