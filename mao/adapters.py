"""Local agent launch templates and safety checks."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import posixpath
import re
from types import MappingProxyType
from typing import Any, Callable, Mapping, Sequence

from mao.errors import ConflictError, SafetyError, ValidationError
from mao.models import ADAPTER_NAMES, DEFAULT_TIMEOUT_SEC, normalize_system_alias, validate_safe_id
from mao.outcome import canonical_json, declaration_path, digest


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
CODEX_WEB_SEARCH_MODES = ("disabled", "cached", "indexed", "live")
DEFAULT_CODEX_WEB_SEARCH = "disabled"
PROTOCOL_MODES = ("standard", "combined", "minimal")
CODEX_EFFORTS = ("none", "minimal", "low", "medium", "high", "xhigh")
CODEX_FIXED_OPTIONS = (
    "--skip-git-repo-check", "--ignore-rules",
    "--disable", "hooks", "--disable", "plugins", "--disable", "apps",
    "-c", "project_root_markers=[]",
)
CODEX_EXEC_FLAGS = (
    ("--sandbox", "-s"), ("--cd", "-C"), ("--json",), ("--output-last-message", "-o"),
    ("--skip-git-repo-check",), ("--web-search",), ("--ignore-rules",),
    ("--disable",), ("--config", "-c"), ("--model", "-m"),
)

_SSH_HOST_RE = re.compile(r"^[A-Za-z0-9._@:\[\]-]+$")
_PLACEHOLDER_RE = re.compile(
    r"\{(brief|dispatch_id|launch_token|task_id|task_dir|result_file|receipt_file|prompt)\}"
)
_SKIP_PERMISSIONS_FLAG_RE = re.compile(
    r"(?<![A-Za-z0-9_-])--dangerously-skip-permissions(?![A-Za-z0-9_-])"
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


@dataclass(frozen=True)
class AdapterOps:
    """Flat, immutable registration record describing one local adapter."""

    name: str
    managed: bool
    launch_owner: str
    output_protocol: str
    default_binary: str | None
    config_dir_env: str | None
    default_config_dir: str | None
    probe_mode: tuple[str, ...] | None
    extra_cache_keys: tuple[str, ...]
    describe_sandbox: Callable[[str, str | None, bool], str]
    describe_capabilities: Callable[[str, str | None, bool, bool, str], tuple[str, ...]]
    build_command: Callable[[dict[str, Any]], tuple[list[str], str | None, list[str], list[str], bool]]
    efforts: tuple[str, ...] = ()
    usage_format: str | None = None
    probe_extra: Callable[
        [str, str, str, Callable[[str, tuple[str, ...], str], str]],
        tuple[bool | None, dict[str, Any]],
    ] | None = None
    validate_cache_extra: Callable[[dict[str, Any]], bool] | None = None
    file_only_hint: str | None = None


def describe_adapter(
    adapter: str, *, host: str = "local", codex_sandbox: str = "workspace-write",
    permission_mode: str | None = None, skip_permissions: bool = False,
    allow_interactive_tools: bool = False,
    codex_web_search: str = DEFAULT_CODEX_WEB_SEARCH,
) -> AdapterDescriptor:
    ops = ADAPTERS.get(adapter)
    if ops is None:
        raise ValidationError(f"Unsupported adapter {adapter!r}")
    if host != "local":
        raise ValidationError("Use dispatch ssh for managed remote report execution")
    if adapter == "codex" and codex_sandbox not in CODEX_SANDBOX_MODES:
        raise SafetyError(f"Unsupported Codex sandbox {codex_sandbox!r}")
    if adapter == "codex" and codex_web_search not in CODEX_WEB_SEARCH_MODES:
        raise ValidationError(
            f"Invalid Codex web_search {codex_web_search!r}; expected one of {', '.join(CODEX_WEB_SEARCH_MODES)}",
            details={"web_search": codex_web_search, "allowed": list(CODEX_WEB_SEARCH_MODES)},
        )
    sandbox = ops.describe_sandbox(codex_sandbox, permission_mode, allow_interactive_tools)
    capabilities = ops.describe_capabilities(
        codex_sandbox, permission_mode, skip_permissions, allow_interactive_tools, codex_web_search
    )
    return AdapterDescriptor(
        launch_owner=ops.launch_owner,
        transport="local-argv",
        output_protocol=ops.output_protocol,
        sandbox="bypassed" if skip_permissions else sandbox,
        cancel="process-group",
        liveness="pid+process-group",
        capabilities=capabilities,
    )


def validate_launch_requirements(descriptor: AdapterDescriptor, task_spec: dict[str, Any]) -> None:
    if not descriptor.capabilities:
        raise ValidationError("Adapter configuration is not eligible for managed dispatch")
    access = task_spec["workspace"]["access"]
    if task_spec["effects"] and "effects" not in descriptor.capabilities:
        raise ValidationError("Adapter configuration does not support TaskSpec effects")
    if descriptor.launch_owner == "unowned_launch":
        if access == "write":
            raise SafetyError("unowned_launch cannot start a write-access workspace")
    elif f"workspace-{access}" not in descriptor.capabilities:
        raise ValidationError(f"Adapter configuration does not support TaskSpec workspace access {access!r}")


def validate_minimal_protocol_eligibility(
    task_spec: Mapping[str, Any],
    *,
    adapter: str,
    allow_interactive_tools: bool,
    result_file: str | None,
) -> None:
    """Enforce the hard deterministic boundary for zero-protocol minimal report launches."""
    if adapter not in MANAGED_ADAPTERS:
        raise ValidationError("Minimal protocol requires a managed adapter (claude, agy, or codex)")
    if allow_interactive_tools:
        raise SafetyError(
            "Minimal protocol forbids interactive or widened tool grants; use the standard Tier 2 flow"
        )
    if task_spec["risk"] != "low":
        raise SafetyError(
            f"Minimal protocol requires low risk (got {task_spec['risk']!r}); use the standard Tier 2 flow"
        )
    if task_spec.get("effects"):
        raise SafetyError(
            "Minimal protocol forbids TaskSpec effects; use the standard Tier 2 flow"
        )
    if task_spec.get("allow_no_op"):
        raise ValidationError(
            "Minimal protocol does not support allow_no_op TaskSpecs; use the standard Tier 2 flow"
        )
    workspace = task_spec["workspace"]
    if workspace["kind"] != "task_dir" or workspace["access"] != "write":
        raise ValidationError(
            "Minimal protocol requires a writable task_dir workspace; use the standard Tier 2 flow"
        )
    outcomes = task_spec["required_outcomes"]
    if len(outcomes) != 1 or outcomes[0]["kind"] != "file_set":
        raise ValidationError(
            "Minimal protocol requires exactly one file_set outcome; use the standard Tier 2 flow"
        )
    if not result_file or not str(result_file).strip():
        raise ValidationError("Minimal protocol requires an explicit result_file")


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
    outcome_binding_hash: str | None
    _worktree_json: str | None
    prompt_prefix: str | None = None
    launch_token: str | None = None
    protocol_mode: str = "standard"
    web_search: str | None = None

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
        payload = {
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
            "outcome_binding_hash": self.outcome_binding_hash,
            "worktree": json.loads(self._worktree_json) if self._worktree_json else None,
        }
        if self.protocol_mode != "standard":
            payload["protocol_mode"] = self.protocol_mode
        if self.web_search is not None:
            payload["web_search"] = self.web_search
        return payload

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


def _normalize_required_outcomes(
    required_outcomes: Sequence[Mapping[str, Any]] | None,
) -> list[dict[str, Any]]:
    if required_outcomes is None:
        return []
    if isinstance(required_outcomes, (str, bytes)) or not isinstance(required_outcomes, Sequence):
        raise ValidationError("required_outcomes must be a sequence of mappings")
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in required_outcomes:
        if not isinstance(item, Mapping):
            raise ValidationError("Each required_outcomes entry must be a mapping")
        raw_id = item.get("id")
        if not isinstance(raw_id, str):
            raise ValidationError("required_outcomes.id must be a string")
        outcome_id = validate_safe_id(raw_id, "required_outcomes.id")
        if outcome_id in seen:
            raise ValidationError(f"Duplicate required outcome id: {outcome_id!r}")
        seen.add(outcome_id)
        raw_kind = item.get("kind")
        kind: str | None = None
        if raw_kind is not None:
            if not isinstance(raw_kind, str) or not raw_kind.strip() or any(
                ch in raw_kind for ch in ("\x00", "\r", "\n")
            ):
                raise ValidationError("required_outcomes.kind must be a non-empty single-line string")
            kind = raw_kind.strip()
        path: str | None = None
        params = item.get("params")
        if isinstance(params, Mapping) and params.get("path") is not None:
            raw_path = params.get("path")
            if not isinstance(raw_path, str) or not raw_path.strip() or any(
                ch in raw_path for ch in ("\x00", "\r", "\n")
            ):
                raise ValidationError("required_outcomes.params.path must be a non-empty single-line string")
            path = raw_path.strip()
        normalized.append({"id": outcome_id, "kind": kind, "path": path})
    return normalized


def _relative_result_ref(result_file: str | None, base_dir: str | None) -> str | None:
    if not result_file or not base_dir:
        return None
    try:
        rel = Path(result_file).resolve(strict=False).relative_to(Path(base_dir).resolve(strict=False)).as_posix()
    except ValueError:
        return None
    if not rel or rel == "." or Path(rel).is_absolute() or "\\" in rel or ".." in Path(rel).parts:
        return None
    return rel


def _declaration_example_items(
    outcomes: Sequence[dict[str, Any]],
    *,
    result_ref: str | None,
) -> list[dict[str, str]]:
    if not outcomes:
        return [{"id": "deliverable", "ref": "<relative/path/to/deliverable>"}]
    items: list[dict[str, str]] = []
    for item in outcomes:
        entry: dict[str, str] = {"id": item["id"]}
        if item.get("path"):
            entry["ref"] = item["path"]
        elif item.get("kind") == "git_diff":
            pass
        else:
            entry["ref"] = (
                result_ref
                if (len(outcomes) == 1 and result_ref)
                else "<relative/path/to/deliverable>"
            )
        items.append(entry)
    return items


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
    outcome_file: str | None = None,
    include_effects: bool = True,
    protocol_mode: str = "standard",
    required_outcomes: Sequence[Mapping[str, Any]] | None = None,
    workdir: str | None = None,
) -> str:
    """Build the standardized headless worker prompt enforcing brief-first and receipt rules."""
    if protocol_mode not in PROTOCOL_MODES:
        raise ValidationError(
            f"Invalid protocol_mode {protocol_mode!r}; expected one of {', '.join(PROTOCOL_MODES)}",
            details={"protocol_mode": protocol_mode, "allowed": list(PROTOCOL_MODES)},
        )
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
    target_deliverable = result_file or "the deliverable path specified in the brief"
    normalized_outcomes = _normalize_required_outcomes(required_outcomes)
    result_ref = _relative_result_ref(result_file, workdir or task_dir_str)
    example_items = _declaration_example_items(normalized_outcomes, result_ref=result_ref)

    if protocol_mode == "minimal" and not read_only:
        lines: list[str] = [
            f"Read the task brief at {brief_str} first before taking any action.",
            "",
            "Dispatch Metadata:",
            f"- Dispatch ID: {dispatch_str}",
            f"- Task ID: {task_str}",
            f"- Task Directory: {task_dir_str}",
            f"- Deliverable / Result File: {target_deliverable}",
        ]
        if retry_of:
            lines.extend(
                [
                    "",
                    f"Retry Context: This dispatch is a retry of prior dispatch '{retry_of}'.",
                    f"- What changed: {change_summary.strip() if change_summary and change_summary.strip() else 'See updated brief.'}",
                    f"- Reuse {task_dir_str} and any existing partial output on disk; do not redo finished work.",
                ]
            )
        lines.extend(
            [
                "",
                "Execution Requirements:",
                f"1. Write the complete deliverable directly to {target_deliverable}.",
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
        lines.append(
            f"3. Once {target_deliverable} is written and saved, exit normally. "
            "No separate receipt or outcome JSON file is required for this minimal report task."
        )
        body = "\n".join(lines)
        if prefix_clean is not None:
            if "\n" in prefix_clean:
                return f"{prefix_clean}\n\n{body}"
            return f"{prefix_clean} {body}"
        return body

    lines = [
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
    if normalized_outcomes:
        outcome_summary = ", ".join(
            f"{item['id']} ({item['kind']})" if item.get("kind") else item["id"]
            for item in normalized_outcomes
        )
        lines.append(f"- Required Outcomes: {outcome_summary}")

    if retry_of:
        lines.extend(
            [
                "",
                f"Retry Context: This dispatch is a retry of prior dispatch '{retry_of}'.",
                f"- What changed: {change_summary.strip() if change_summary and change_summary.strip() else 'See updated brief.'}",
                f"- Reuse {task_dir_str} and any existing partial output on disk; do not redo finished work.",
            ]
        )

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

    if include_effects:
        lines.extend([
            "   Send the coordinator proposed effect IDs and idempotency keys for approval before execution. "
            "Report any direct external write with its effect ID so the coordinator can record it:",
            f"     mao effect event {dispatch_str} --effect <effect-id> --state unmediated",
        ])
    if read_only:
        lines.append("   Include the outcome items and actual completion in your final message for coordinator declaration.")
    elif protocol_mode == "combined":
        combined_example = {
            "dispatch_id": dispatch_str,
            "launch_token": "<launch token above>",
            "outcome": "succeeded",
            "summary": "<what was done>",
            "files_changed": [result_ref] if result_ref else ["<relative/path>"],
            "remaining_work": "",
            "completion": "complete",
            "declaration": {
                "summary": "<what was delivered>",
                "items": example_items,
            },
        }
        if normalized_outcomes:
            ids_text = ", ".join(f'"{item["id"]}"' for item in normalized_outcomes)
            combined_item_rule = (
                f"declaration.items must use the TaskSpec required outcome id(s): {ids_text}. "
                'When present, the deliverable path goes in "ref" (relative, never absolute or containing ".."), not "path".'
            )
        else:
            combined_item_rule = (
                'Each declaration item names a required outcome id from the TaskSpec; the deliverable path goes in "ref" '
                '(relative, never absolute or containing ".."), not "path".'
            )
        lines.extend([
            f"3. Write the single combined token-bound receipt and outcome declaration to {effective_receipt} "
            "as JSON, exactly in this shape (remaining_work is a string, never a list):",
            f"   {json.dumps(combined_example, ensure_ascii=False)}",
            '   outcome is "succeeded" or "failed"; completion is one of "complete", "no_op", "partial", "failed", "unknown". '
            f"{combined_item_rule}",
            "   The coordinator ingests this file and reviews the outcome independently.",
        ])
    else:
        receipt_example = {
            "dispatch_id": dispatch_str,
            "launch_token": "<launch token above>",
            "outcome": "succeeded",
            "summary": "<what was done>",
            "files_changed": [result_ref] if result_ref else ["<relative/path>"],
            "remaining_work": "",
        }
        outcome_example = {
            "dispatch_id": dispatch_str,
            "launch_token": "<launch token above>",
            "completion": "complete",
            "declaration": {
                "summary": "<what was delivered>",
                "items": example_items,
            },
        }
        if normalized_outcomes:
            ids_text = ", ".join(f'"{item["id"]}"' for item in normalized_outcomes)
            standard_item_rule = (
                f"declaration.items must use the TaskSpec required outcome id(s): {ids_text}. "
                'When present, the deliverable path goes in "ref" (a relative path, never absolute or containing ".."), '
                'not "path". declaration.summary and declaration.remaining_work are optional, but when present '
                "must be non-empty strings (omit remaining_work when nothing remains)."
            )
        else:
            standard_item_rule = (
                "Each declaration item names a required outcome id from the TaskSpec (replace "
                "\"deliverable\" above); the deliverable path goes in "
                '"ref" (a relative path, never absolute or containing ".."), not "path". '
                "declaration.summary and declaration.remaining_work are optional, but when present "
                "must be non-empty strings (omit remaining_work when nothing remains)."
            )
        lines.extend([
            f"3. Write the token-bound completion receipt to {effective_receipt} as JSON, exactly "
            "in this shape (remaining_work is a string, never a list):",
            f"   {json.dumps(receipt_example, ensure_ascii=False)}",
            '   outcome is "succeeded" or "failed"; summary and remaining_work are strings; '
            "files_changed is a list of path strings.",
            f"4. Write the separate outcome declaration to {outcome_file or declaration_path(task_dir_str, dispatch_str)} "
            "as JSON, exactly in this shape:",
            f"   {json.dumps(outcome_example, ensure_ascii=False)}",
            '   completion is one of "complete", "no_op", "partial", "failed", "unknown". '
            f"{standard_item_rule}",
            "   The coordinator ingests the files and reviews the outcome.",
        ])

    lines.append(
        f"Record passive progress with `mao dispatch note {dispatch_str} --note <status>`. "
        "Use `mao msg ask --question <question>` for blocking questions."
    )

    body = "\n".join(lines)
    if prefix_clean is not None:
        if "\n" in prefix_clean:
            return f"{prefix_clean}\n\n{body}"
        return f"{prefix_clean} {body}"
    return body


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
) -> tuple[list[str], str, list[str], list[str], bool]:
    exe = _validate_binary(binary or "claude")

    if effort is not None and effort not in CLAUDE_EFFORTS:
        raise ValidationError(
            f"Invalid claude effort {effort!r}; expected one of {', '.join(CLAUDE_EFFORTS)}",
            details={"effort": effort, "allowed": list(CLAUDE_EFFORTS)},
        )

    if permission_mode == "bypassPermissions":
        raise SafetyError(
            "Managed dispatch requires an enforced agent permission mode",
            details={"permission_mode": permission_mode},
        )

    if permission_mode is not None and permission_mode not in ALL_CLAUDE_PERMISSION_MODES:
        raise ValidationError(
            f"Invalid claude permission_mode {permission_mode!r}; expected one of {', '.join(ALL_CLAUDE_PERMISSION_MODES)}",
            details={"permission_mode": permission_mode, "allowed": list(ALL_CLAUDE_PERMISSION_MODES)},
        )

    explicit_allowed = _normalize_tools(allowed_tools) if allowed_tools is not None else None
    explicit_disallowed = _normalize_tools(disallowed_tools) if disallowed_tools is not None else []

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

    cmd = [exe, "-p", "--permission-mode", effective_mode]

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
        False,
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
    timeout_sec: int,
) -> tuple[list[str], str, list[str], list[str], bool]:
    exe = _validate_binary(binary or "agy")

    if effort is not None and effort not in AGY_EFFORTS:
        raise ValidationError(
            f"Invalid agy effort {effort!r}; expected one of {', '.join(AGY_EFFORTS)}",
            details={"effort": effort, "allowed": list(AGY_EFFORTS)},
        )

    if permission_mode == "bypassPermissions":
        raise SafetyError("Managed dispatch requires an enforced agent permission mode", details={"permission_mode": permission_mode})
    effective_mode = permission_mode or DEFAULT_AGY_MODE
    if effective_mode not in AGY_MODES:
        raise ValidationError(
            f"Invalid agy mode {effective_mode!r}; expected one of {', '.join(AGY_MODES)}",
            details={"mode": effective_mode, "allowed": list(AGY_MODES)},
        )

    cmd: list[str] = [exe, "--mode", effective_mode]

    if not allow_interactive_tools:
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

    return cmd, effective_mode, [], [], False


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
    for idx, raw_token in enumerate(command_template):
        if not isinstance(raw_token, str):
            raise ValidationError(f"command_template[{idx}] must be a string")
        if "\x00" in raw_token:
            raise ValidationError(f"command_template[{idx}] must not contain NUL bytes")
        if idx == 0 and not raw_token.strip():
            raise ValidationError("command_template[0] (executable) must be non-empty")
        if _SKIP_PERMISSIONS_FLAG_RE.search(raw_token):
            raise SafetyError("Command templates cannot include --dangerously-skip-permissions")
        token = _PLACEHOLDER_RE.sub(lambda m: replacements[m.group(1)], raw_token)
        rendered.append(token)

    return rendered, None, [], [], False


def _build_codex_command(
    *, binary: str | None, model: str | None, effort: str | None, sandbox: str,
    workdir: str, last_message_file: str, prompt: str, writable_roots: Sequence[str] = (),
    web_search: str = DEFAULT_CODEX_WEB_SEARCH,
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
    if web_search not in CODEX_WEB_SEARCH_MODES:
        raise ValidationError(
            f"Invalid Codex web_search {web_search!r}; expected one of {', '.join(CODEX_WEB_SEARCH_MODES)}",
            details={"web_search": web_search, "allowed": list(CODEX_WEB_SEARCH_MODES)},
        )

    project = json.dumps(workdir, ensure_ascii=False)
    cmd = [
        exe, "exec", "--sandbox", sandbox, "-C", workdir, "--json", "-o", last_message_file,
        "--web-search", web_search,
        "-c", 'approval_policy="never"', *CODEX_FIXED_OPTIONS,
        "-c", f"sandbox_workspace_write.writable_roots={json.dumps(list(writable_roots), ensure_ascii=False)}",
        "-c", "sandbox_workspace_write.network_access=false",
        "-c", f'projects={{{project}={{trust_level="untrusted"}}}}',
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


def _managed_capabilities(
    _codex_sandbox: str,
    permission_mode: str | None,
    skip_permissions: bool,
    allow_interactive_tools: bool,
    _codex_web_search: str,
) -> tuple[str, ...]:
    if not skip_permissions and not allow_interactive_tools and permission_mode != "plan":
        return ("workspace-write", "effects")
    return ()


def _codex_capabilities(
    codex_sandbox: str,
    _permission_mode: str | None,
    _skip_permissions: bool,
    _allow_interactive_tools: bool,
    codex_web_search: str,
) -> tuple[str, ...]:
    access = "read" if codex_sandbox == "read-only" else "write"
    if codex_web_search != "disabled":
        return (f"workspace-{access}", "effects", "web-search")
    return (f"workspace-{access}", "effects")


def _generic_capabilities(
    _codex_sandbox: str,
    _permission_mode: str | None,
    skip_permissions: bool,
    _allow_interactive_tools: bool,
    _codex_web_search: str,
) -> tuple[str, ...]:
    return ("unowned-launch",) if not skip_permissions else ()


def _build_claude_from_ctx(
    ctx: dict[str, Any],
) -> tuple[list[str], str | None, list[str], list[str], bool]:
    return _build_claude_command(
        binary=ctx["binary"],
        prompt=ctx["prompt"],
        task_dir=ctx["additional_dir"],
        model=ctx["model"],
        effort=ctx["effort"],
        permission_mode=ctx["permission_mode"],
        allowed_tools=ctx["allowed_tools"],
        disallowed_tools=ctx["disallowed_tools"],
        allow_interactive_tools=ctx["allow_interactive_tools"],
    )


def _build_agy_from_ctx(
    ctx: dict[str, Any],
) -> tuple[list[str], str | None, list[str], list[str], bool]:
    return _build_agy_command(
        binary=ctx["binary"],
        prompt=ctx["prompt"],
        task_dir=ctx["additional_dir"],
        model=ctx["model"],
        effort=ctx["effort"],
        permission_mode=ctx["permission_mode"],
        allow_interactive_tools=ctx["allow_interactive_tools"],
        timeout_sec=ctx["timeout_sec"],
    )


def _build_codex_from_ctx(
    ctx: dict[str, Any],
) -> tuple[list[str], str | None, list[str], list[str], bool]:
    last_message_file = ctx["last_message_file"]
    assert last_message_file is not None
    cmd = _build_codex_command(
        binary=ctx["binary"],
        model=ctx["model"],
        effort=ctx["effort"],
        sandbox=ctx["sandbox"],
        workdir=ctx["workdir"],
        last_message_file=last_message_file,
        prompt=ctx["prompt"],
        writable_roots=ctx["writable_roots"],
        web_search=ctx["web_search"],
    )
    return cmd, None, [], [], False


def _build_generic_from_ctx(
    ctx: dict[str, Any],
) -> tuple[list[str], str | None, list[str], list[str], bool]:
    return _build_generic_command(
        command_template=ctx["command_template"],
        brief_path=ctx["brief_path"],
        dispatch_id=ctx["dispatch_id"],
        task_id=ctx["task_id"],
        task_dir=ctx["task_dir"],
        result_file=ctx["result_file"],
        receipt_file=ctx["receipt_file"],
        prompt=ctx["prompt"],
        launch_token=ctx["launch_token"],
    )


def _probe_codex_extra(
    path: str,
    help_text: str,
    home: str,
    probe_output: Callable[[str, tuple[str, ...], str], str],
) -> tuple[bool | None, dict[str, Any]]:
    if not re.search(r"\bexec\b", help_text):
        return False, {"exec_flags": None}
    exec_help = probe_output(path, ("exec", "--help"), home)
    tokens = set(re.findall(r"[\w-]+", exec_help))
    flags = [aliases[0] for aliases in CODEX_EXEC_FLAGS if tokens.intersection(aliases)]
    supported = len(flags) == len(CODEX_EXEC_FLAGS) and {"workspace-write", "read-only"} <= tokens
    return supported, {"exec_flags": flags}


def _validate_codex_cache_extra(item: dict[str, Any]) -> bool:
    flags = item["exec_flags"]
    known_flags = tuple(aliases[0] for aliases in CODEX_EXEC_FLAGS)
    return flags is None or (isinstance(flags, list) and all(flag in known_flags for flag in flags))


ADAPTERS: MappingProxyType[str, AdapterOps] = MappingProxyType({
    "claude": AdapterOps(
        name="claude",
        managed=True,
        launch_owner="mao",
        output_protocol="log+receipt",
        default_binary="claude",
        config_dir_env="CLAUDE_CONFIG_DIR",
        default_config_dir="~/.claude",
        probe_mode=("-p", "--permission-mode", DEFAULT_CLAUDE_PERMISSION_MODE),
        extra_cache_keys=(),
        describe_sandbox=lambda _sb, pm, _ai: f"claude:{pm or DEFAULT_CLAUDE_PERMISSION_MODE}",
        describe_capabilities=_managed_capabilities,
        build_command=_build_claude_from_ctx,
        efforts=CLAUDE_EFFORTS, usage_format="claude_json",
    ),
    "agy": AdapterOps(
        name="agy",
        managed=True,
        launch_owner="mao",
        output_protocol="log+receipt",
        default_binary="agy",
        config_dir_env=None,
        default_config_dir="~/.gemini/antigravity-cli",
        probe_mode=("-p", "--mode", DEFAULT_AGY_MODE, "--sandbox"),
        extra_cache_keys=(),
        describe_sandbox=lambda _sb, _pm, ai: "agy:sandboxed" if not ai else "agy:unsandboxed",
        describe_capabilities=_managed_capabilities,
        build_command=_build_agy_from_ctx,
        efforts=AGY_EFFORTS, usage_format="agy_json",
        # Headless agy may ask for a shell just to open the brief. Guide the first tool choice.
        file_only_hint="Use built-in file reading and editing tools only. Do not invoke shell commands.",
    ),
    "codex": AdapterOps(
        name="codex",
        managed=True,
        launch_owner="mao",
        output_protocol="jsonl+last-message",
        default_binary="codex",
        config_dir_env="CODEX_HOME",
        default_config_dir="~/.codex",
        probe_mode=("exec", "--sandbox", "read-only"),
        extra_cache_keys=("exec_flags",),
        describe_sandbox=lambda sb, _pm, _ai: sb,
        describe_capabilities=_codex_capabilities,
        build_command=_build_codex_from_ctx,
        efforts=CODEX_EFFORTS, usage_format="codex_jsonl",
        probe_extra=_probe_codex_extra,
        validate_cache_extra=_validate_codex_cache_extra,
    ),
    "generic": AdapterOps(
        name="generic",
        managed=False,
        launch_owner="unowned_launch",
        output_protocol="log+receipt",
        default_binary=None,
        config_dir_env=None,
        default_config_dir=None,
        probe_mode=None,
        extra_cache_keys=(),
        describe_sandbox=lambda _sb, _pm, _ai: "caller-controlled",
        describe_capabilities=_generic_capabilities,
        build_command=_build_generic_from_ctx,
    ),
})
MANAGED_ADAPTERS: tuple[str, ...] = tuple(name for name, ops in ADAPTERS.items() if ops.managed)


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
    if host == "local":
        paths.append(("outcome", host, str(declaration_path(workdir, spec["dispatch_id"]))))
    if spec["adapter"] == "codex" and spec["env"].get("CODEX_HOME"):
        paths.append(("codex_home", host, spec["env"]["CODEX_HOME"]))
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
    web_search: str | None = None,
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
    outcome_binding_hash: str | None = None,
    worktree: dict[str, Any] | None = None,
    protocol_mode: str = "standard",
    structured_usage: bool = False,
    include_effects: bool = True,
    required_outcomes: Sequence[Mapping[str, Any]] | None = None,
) -> LaunchSpec:
    """Validate safety rules and render a local LaunchSpec."""
    if protocol_mode not in PROTOCOL_MODES:
        raise ValidationError(
            f"Invalid protocol_mode {protocol_mode!r}; expected one of {', '.join(PROTOCOL_MODES)}",
            details={"protocol_mode": protocol_mode, "allowed": list(PROTOCOL_MODES)},
        )
    if host != "local" or env_path is not None:
        raise ValidationError("Use dispatch ssh for managed remote report execution")
    if worktree is not None:
        raise ValidationError("Bind a coding TaskSpec and registered git_worktree workspace")
    if dangerously_skip_permissions:
        raise SafetyError("Managed dispatch does not allow skipping worker permissions")
    if adapter not in ADAPTERS:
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
    brief_str, task_dir_str, workdir_str, state_dir_str = (
        normalize_system_alias(v) for v in (brief_str, task_dir_str, workdir_str, state_dir_str)
    )
    result_file = normalize_system_alias(result_file) if result_file else result_file
    log_file = normalize_system_alias(log_file) if log_file else log_file

    if not isinstance(timeout_sec, int) or isinstance(timeout_sec, bool) or timeout_sec <= 0:
        raise ValidationError("timeout_sec must be a positive integer", details={"timeout_sec": timeout_sec})

    if validate_brief_exists and not Path(brief_str).is_file():
        raise ValidationError(
            f"Task brief file not found on local host: {brief_str}",
            details={"brief_path": brief_str},
        )

    control_dir = Path(state_dir_str).absolute() / "specs"
    manifest_file = str(control_dir / f"wrk-{dispatch_str}.json")
    last_message_file = str(control_dir / f"{dispatch_str}.last-message.md") if adapter == "codex" else None
    codex_sandbox = "workspace-write" if sandbox is None else sandbox
    codex_web_search = DEFAULT_CODEX_WEB_SEARCH if web_search is None else web_search
    if adapter == "codex":
        if codex_sandbox not in CODEX_SANDBOX_MODES:
            raise SafetyError(f"Unsupported Codex sandbox {codex_sandbox!r}")
        if codex_web_search not in CODEX_WEB_SEARCH_MODES:
            raise ValidationError(
                f"Invalid Codex web_search {codex_web_search!r}; expected one of {', '.join(CODEX_WEB_SEARCH_MODES)}",
                details={"web_search": codex_web_search, "allowed": list(CODEX_WEB_SEARCH_MODES)},
            )
        if any(value is not None for value in (
            command_template, permission_mode, allowed_tools, disallowed_tools, env_path,
        )) or allow_interactive_tools or dangerously_skip_permissions:
            raise SafetyError("Codex accepts only typed launch options; command, tool and permission overrides are forbidden")
        workdir_str = os.path.realpath(workdir_str)
    else:
        if sandbox is not None:
            raise ValidationError("--sandbox is supported by the Codex adapter")
        if web_search is not None:
            raise ValidationError("--web-search is supported by the Codex adapter")
        if adapter != "generic" and command_template is not None:
            raise ValidationError("Command passthrough requires the generic adapter")
    if protocol_mode == "minimal":
        if adapter not in MANAGED_ADAPTERS:
            raise ValidationError("Minimal protocol requires a managed adapter (claude, agy, or codex)")
        if adapter == "codex" and codex_sandbox == "read-only":
            raise ValidationError("Minimal protocol does not apply to read-only Codex launches")
        if not result_file or not str(result_file).strip():
            raise ValidationError("Minimal protocol requires an explicit result_file")
    private_protocol = (
        adapter in ("claude", "agy")
        or (adapter == "codex" and codex_sandbox == "workspace-write")
    )
    additional_dir = task_dir_str
    codex_home_dir: Path | None = None
    if private_protocol or adapter == "codex":
        state_root = Path(state_dir_str).resolve()
        workspace_root = Path(workdir_str).resolve()
        control_roots = ("protocols", "codex-homes", "specs", "logs", "effect-locks", "effect-mock", "effect-command")
        if (state_root.is_relative_to(workspace_root)
                or workspace_root == Path("/tmp").resolve()
                or any(workspace_root.is_relative_to(state_root / name) for name in control_roots)):
            raise SafetyError("Choose a workspace outside shared control and temporary directories")
        if private_protocol:
            protocol_parent = state_root / "protocols"
            if protocol_parent.is_symlink():
                raise SafetyError(f"Refused symlinked protocol directory: {protocol_parent}")
            protocol_dir = protocol_parent / dispatch_str
            if os.path.lexists(protocol_dir):
                raise ConflictError(f"Refused pre-existing protocol directory: {protocol_dir}")
            additional_dir = str(protocol_dir)
        if adapter == "codex":
            codex_homes_parent = state_root / "codex-homes"
            if codex_homes_parent.is_symlink():
                raise SafetyError(f"Refused symlinked Codex home parent directory: {codex_homes_parent}")
            codex_home_dir = codex_homes_parent / dispatch_str
            if os.path.lexists(codex_home_dir):
                raise ConflictError(f"Refused pre-existing Codex home directory: {codex_home_dir}")

    receipt_file = str(Path(additional_dir) / f"{dispatch_str}.receipt.json")
    logs_dir = Path(task_dir_str) if not private_protocol else Path(state_dir_str) / "logs"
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
        outcome_file=str(declaration_path(workdir_str, dispatch_str)),
        read_only=(
            (adapter == "codex" and codex_sandbox == "read-only")
            or adapter == "generic"
        ),
        include_effects=include_effects,
        protocol_mode=protocol_mode,
        required_outcomes=required_outcomes,
        workdir=workdir_str,
    )

    inner_command, eff_mode, eff_allowed, eff_disallowed, skip_perms = ADAPTERS[adapter].build_command({
        "binary": binary,
        "prompt": prompt,
        "task_dir": task_dir_str,
        "additional_dir": additional_dir,
        "workdir": workdir_str,
        "model": model,
        "effort": effort,
        "permission_mode": permission_mode,
        "allowed_tools": allowed_tools,
        "disallowed_tools": disallowed_tools,
        "allow_interactive_tools": allow_interactive_tools,
        "timeout_sec": timeout_sec,
        "sandbox": codex_sandbox,
        "web_search": codex_web_search,
        "last_message_file": last_message_file,
        "writable_roots": (additional_dir,) if private_protocol else (),
        "command_template": command_template,
        "brief_path": brief_str,
        "dispatch_id": dispatch_str,
        "task_id": task_str,
        "result_file": result_file,
        "receipt_file": receipt_file,
        "launch_token": token_clean,
    })
    if structured_usage and ADAPTERS[adapter].usage_format in ("claude_json", "agy_json"):
        inner_command[1:1] = ["--output-format", "json"]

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
    if codex_home_dir is not None:
        env["CODEX_HOME"] = str(codex_home_dir)

    spec = LaunchSpec(
        adapter=adapter,
        host=host_str,
        workdir=workdir_str,
        _inner_command=tuple(inner_command),
        _exec_command=tuple(inner_command),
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
        descriptor=describe_adapter(
            adapter, host=host_str, codex_sandbox=codex_sandbox, permission_mode=eff_mode,
            skip_permissions=skip_perms, allow_interactive_tools=allow_interactive_tools,
            codex_web_search=codex_web_search,
        ),
        approval_policy="never" if adapter == "codex" else None,
        timeout_sec=timeout_sec,
        stall_timeout_sec=stall_timeout_sec,
        outcome_binding_hash=outcome_binding_hash,
        _worktree_json=canonical_json(worktree) if worktree is not None else None,
        prompt_prefix=normalized_prefix,
        launch_token=token_clean,
        protocol_mode=protocol_mode,
        web_search=(
            codex_web_search
            if adapter == "codex" and codex_web_search != DEFAULT_CODEX_WEB_SEARCH
            else None
        ),
    )
    assert_distinct_launch_paths(launch_paths(spec.to_dict()))
    if "workspace-write" in spec.descriptor.capabilities and result_file:
        if not Path(result_file).resolve().is_relative_to(Path(workdir_str).resolve()):
            raise SafetyError("Result path must be inside the writable workspace")
    return spec
