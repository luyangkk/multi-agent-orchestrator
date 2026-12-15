"""Agent launch command templates, safety enforcement, and SSH wrapping for mao."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path, PurePosixPath
import re
import shlex
from typing import Any, Mapping, Sequence

from mao.errors import SafetyError, ValidationError
from mao.models import ADAPTER_NAMES, DEFAULT_TIMEOUT_SEC, validate_safe_id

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


@dataclass
class LaunchSpec:
    """Fully rendered, safety-checked launch specification for a headless worker."""

    adapter: str
    host: str
    workdir: str
    inner_command: list[str]
    exec_command: list[str]
    env: dict[str, str]
    permission_mode: str | None
    allowed_tools: list[str]
    disallowed_tools: list[str]
    skip_permissions: bool
    prompt: str
    receipt_file: str
    prompt_prefix: str | None = None
    launch_token: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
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
        }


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

    if result_file:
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
            (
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

    lines.extend(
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
    retry_of: str | None = None,
    change_summary: str = "",
    model: str | None = None,
    effort: str | None = None,
    permission_mode: str | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    allow_interactive_tools: bool = False,
    dangerously_skip_permissions: bool = False,
    timeout_sec: int = DEFAULT_TIMEOUT_SEC,
    binary: str | None = None,
    command_template: list[str] | None = None,
    env_path: str | None = None,
    validate_brief_exists: bool = True,
    open_gates: Sequence[dict[str, Any]] | None = None,
    prompt_prefix: str | None = None,
    launch_token: str | None = None,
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

    if not isinstance(timeout_sec, int) or isinstance(timeout_sec, bool) or timeout_sec <= 0:
        raise ValidationError("timeout_sec must be a positive integer", details={"timeout_sec": timeout_sec})

    if host_str != "local":
        host_str = validate_ssh_host(host_str)
    elif validate_brief_exists and not Path(brief_str).is_file():
        raise ValidationError(
            f"Task brief file not found on local host: {brief_str}",
            details={"brief_path": brief_str},
        )

    if host_str == "local":
        receipt_file = str(Path(task_dir_str) / f"{dispatch_str}.receipt.json")
    else:
        receipt_file = str(PurePosixPath(task_dir_str) / f"{dispatch_str}.receipt.json")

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
            task_dir=task_dir_str,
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
            task_dir=task_dir_str,
            model=model,
            effort=effort,
            permission_mode=permission_mode,
            allow_interactive_tools=allow_interactive_tools,
            dangerously_skip_permissions=dangerously_skip_permissions,
            timeout_sec=timeout_sec,
        )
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
        )

    return LaunchSpec(
        adapter=adapter,
        host=host_str,
        workdir=workdir_str,
        inner_command=inner_command,
        exec_command=exec_command,
        env=env,
        permission_mode=eff_mode,
        allowed_tools=eff_allowed,
        disallowed_tools=eff_disallowed,
        skip_permissions=skip_perms,
        prompt=prompt,
        receipt_file=receipt_file,
        prompt_prefix=normalized_prefix,
        launch_token=token_clean,
    )
