"""Command-line interface for multi-agent-orchestrator (mao)."""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
import re
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, NoReturn, Sequence

from mao import __version__, outcome, outcome_providers, registry, task_profiles
from mao.adapters import CODEX_SANDBOX_MODES, PROTOCOL_MODES, render_launch_spec
from mao.contracts import (
    create_contract, list_contracts, recheck_contract, show_contract, verify_contract,
)
from mao.db import MaoStore, open_store
from mao.effects import EffectService
from mao.errors import BlockedError, ConflictError, MaoError, NotFoundError, SafetyError, ValidationError
from mao.evidence import (
    DEFAULT_WINDOW_DAYS,
    EVIDENCE_DIMENSIONS,
    EVIDENCE_ROLES,
    compute_stats,
    export_evidence,
    list_evidence,
    record_evidence,
)
from mao.models import (
    ADAPTER_NAMES,
    CAPABILITIES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    FAILURE_CLASSES,
    GATE_CATEGORIES,
    GATE_STATUSES,
    MAX_RECEIPT_FILE_BYTES,
    MESSAGE_KINDS,
    QUESTION_STATUSES,
    RECEIPT_OUTCOMES,
    RUN_STATUSES,
    TASK_STATUSES,
    WORKER_STATUSES,
    normalize_task_path,
    open_regular_nofollow,
    read_bounded_utf8_fd,
)
from mao.orchestration import cli as workflow_cli
from mao.preflight import DEFAULT_TTL, preflight
from mao.probes import (
    DEFAULT_BETA_L_DROP_THRESHOLD,
    DEFAULT_MAX_CASES,
    DEFAULT_MIN_DRIFT_N,
    DEFAULT_MIN_INTERVAL_DAYS,
    DEFAULT_PASS_RATE_DROP_THRESHOLD,
    DEFAULT_SUITE_VERSION,
    _strip_hidden_acceptance,
    get_probe_status,
    list_drift_events,
    list_probe_results,
    load_suite,
    plan_probe,
    record_probe_result,
    render_probe_spec,
    reset_probe_baseline,
)
from mao.routing_data import COLLECTION, identifier, validate_site
from mao import ssh_dispatch
from mao.selector import plan
from mao.shadow import (
    PLAN_STATUSES,
    SHADOW_OUTCOMES,
    VALID_PATHS,
    comparison_report,
    list_comparisons,
    parse_actual_file,
    record_comparison,
    record_outcome,
    show_comparison,
)
from mao._supervisor import is_pid_alive
from mao.worker import (
    WorkerManager,
    _inspect_worker_for_status,
    compute_worker_liveness,
    compute_worker_next_action,
)
from mao.worktrees import (
    WORKTREE_STATUSES,
    claim_worktree,
    create_worktree,
    get_worktree,
    list_worktrees,
    mark_worktree_stale,
    reconcile_worktree,
    release_worktree,
    remove_worktree,
    retain_worktree,
)


def _resolve_state_dir(cli_value: str | None) -> Path:
    if cli_value:
        return Path(cli_value).expanduser().resolve()
    env_val = os.environ.get("MAO_STATE_DIR")
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (Path.cwd() / ".mao").resolve()


def _parse_csv_list(values: list[str] | None) -> list[str]:
    if not values:
        return []
    result: list[str] = []
    for item in values:
        for part in item.split(","):
            stripped = part.strip()
            if stripped:
                result.append(stripped)
    return result


def _parse_options_arg(raw: str | None) -> list[str]:
    if not raw:
        return []
    stripped = raw.strip()
    if stripped.startswith("["):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"Invalid JSON in --options: {exc}") from exc
        if not isinstance(parsed, list) or not all(isinstance(x, str) for x in parsed):
            raise ValidationError("--options JSON must be a list of strings")
        return [x.strip() for x in parsed if x.strip()]
    return [part.strip() for part in stripped.split(",") if part.strip()]


def _read_text_or_file(
    text: str | None,
    file_path: str | None,
    *,
    text_flag: str,
    file_flag: str,
    required: bool = True,
    default: str = "",
) -> str:
    if text is not None and file_path is not None:
        raise ValidationError(f"Specify at most one of {text_flag} or {file_flag}")
    if file_path is not None:
        p = Path(file_path)
        if not p.is_file():
            raise ValidationError(f"File not found for {file_flag}: {p}")
        try:
            value = p.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise ValidationError(f"Could not read {file_flag} ({p}): {exc}") from exc
    elif text is not None:
        value = text
    else:
        value = default
    if required and not value.strip():
        raise ValidationError(f"Provide non-empty input via {text_flag} or {file_flag}")
    return value


def _resolve_env_arg(
    cli_val: str | None,
    env_var: str,
    flag_name: str,
    *,
    required: bool = True,
) -> str | None:
    if cli_val is not None and str(cli_val).strip():
        return str(cli_val).strip()
    env_val = os.environ.get(env_var)
    if env_val is not None and env_val.strip():
        return env_val.strip()
    if required:
        raise ValidationError(f"Missing required {flag_name} (pass {flag_name} or set ${env_var})")
    return None


def _validate_wait_params(timeout: float, poll_interval: float) -> None:
    if not math.isfinite(timeout) or timeout < 0:
        raise ValidationError(
            "--timeout must be a non-negative finite number",
            details={"timeout": timeout},
        )
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValidationError(
            "--poll-interval must be a positive finite number",
            details={"poll_interval": poll_interval},
        )


def _write_receipt_file(
    path: Path, receipt: dict[str, Any], *, launch_token: str | None = None
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix.lower() == ".json":
        json_obj = dict(receipt)
        if launch_token:
            json_obj["launch_token"] = launch_token
        content = json.dumps(json_obj, indent=2) + "\n"
    else:
        files = receipt.get("files_changed") or []
        files_md = "\n".join(f"- `{f}`" for f in files) if files else "- (none recorded)"
        remaining = receipt.get("remaining_work") or "None."
        content = (
            f"# Completion Receipt: {receipt['dispatch_id']}\n\n"
            f"- **Receipt ID:** `{receipt['receipt_id']}`\n"
            f"- **Dispatch ID:** `{receipt['dispatch_id']}`\n"
            f"- **Task ID:** `{receipt['task_id']}`\n"
            f"- **Run ID:** `{receipt['run_id']}`\n"
            f"- **Outcome:** `{receipt['outcome']}`\n"
            f"- **Verification Status:** `{receipt['verification_status']}`\n"
            f"- **Recorded At:** `{receipt['created_at']}`\n\n"
            f"## Summary\n\n{receipt['summary']}\n\n"
            f"## Files Changed\n\n{files_md}\n\n"
            f"## Remaining Work\n\n{remaining}\n"
        )
    try:
        fd = open_regular_nofollow(
            path,
            os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
            0o600,
            harden_mode=0o600,
        )
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.EINVAL, errno.EISDIR):
            raise ValidationError(
                f"Refused symlink or non-regular path for --write-file ({path}): {exc}",
                details={"path": str(path), "errno": exc.errno},
            ) from exc
        raise
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(content)


def _print_output(data: Any, *, as_json: bool, human_text: str | None = None) -> None:
    if as_json:
        print(json.dumps(data, indent=2))
        return
    if human_text is not None:
        print(human_text)
        return
    print(json.dumps(data, indent=2))


def _format_table(headers: list[str], rows: list[list[str]]) -> str:
    if not rows:
        return "(none)"
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    lines = [
        "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)),
        "  ".join("-" * widths[i] for i in range(len(headers))),
    ]
    for row in rows:
        lines.append("  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)))
    return "\n".join(lines)


class _CliUsageError(Exception):
    """Internal exception raised by _MaoArgumentParser.error() for structured handling."""

    def __init__(self, message: str, usage: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.usage = usage


class _MaoArgumentParser(argparse.ArgumentParser):
    """ArgumentParser subclass that raises _CliUsageError instead of printing plain text and exiting."""

    def error(self, message: str) -> NoReturn:
        raise _CliUsageError(message, self.format_usage())


def _argv_has_flag(argv: Sequence[str], flag: str) -> bool:
    """Return True if flag appears in argv before any '--' passthrough separator."""
    for token in argv:
        if token == "--":
            break
        if token == flag:
            return True
    return False


def _emit_error(
    *,
    as_json: bool,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> None:
    if as_json:
        err_obj = {
            "error": {
                "code": code,
                "message": message,
                "details": details if details is not None else {},
            }
        }
        print(json.dumps(err_obj, indent=2), file=sys.stderr)
    else:
        print(f"error [{code}]: {message}", file=sys.stderr)


def _add_outcome_parsers(
    sub: Any, task_sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
) -> None:
    def commands(parent: Any, group: str, help_text: str, dest: str) -> Any:
        parser = parent.add_parser(group, parents=[common], help=help_text)
        return parser.add_subparsers(dest=dest, required=True)

    def json_input(parser: argparse.ArgumentParser, *, required: bool = True) -> None:
        inputs = parser.add_mutually_exclusive_group(required=required)
        inputs.add_argument("--file", help="Read JSON from a file.")
        inputs.add_argument("--value", help="Read inline JSON.")

    specs = commands(task_sub, "spec", "Set or show a versioned TaskSpec.", "spec_action")
    spec_set = specs.add_parser("set", parents=[common])
    spec_show = specs.add_parser("show", parents=[common])
    for parser in (spec_set, spec_show):
        parser.add_argument("task_id")
        parser.add_argument("--version", type=int)
    json_input(spec_set)

    profiles = commands(task_sub, "profile", "List or render portable TaskSpec templates.", "profile_action")
    profiles.add_parser("list", parents=[common])
    profile_render = profiles.add_parser("render", parents=[common])
    profile_render.add_argument("profile")
    profile_render.add_argument("--workspace-id", required=True)

    workspace = commands(sub, "workspace", "Register and claim workspaces.", "action")
    register = workspace.add_parser("register", parents=[common])
    register.add_argument("workspace_id")
    register.add_argument("--kind", choices=outcome.WORKSPACE_KINDS, required=True)
    register.add_argument("--root", required=True)
    register.add_argument("--host", default="local")
    register.add_argument("--provider")
    register.add_argument("--provider-version", default="1")
    register.add_argument("--identity", help="Provider identity as a JSON object.")
    register.add_argument("--rebind", action="store_true")
    register.add_argument("--generation", type=int, help="Expected generation for rebind.")
    workspace.add_parser("show", parents=[common]).add_argument("workspace_id")
    workspace.add_parser("reconcile", parents=[common]).add_argument("workspace_id")
    for action in ("claim", "release"):
        parser = workspace.add_parser(action, parents=[common])
        parser.add_argument("workspace_id")
        parser.add_argument("--dispatch", dest="dispatch_id", required=True)
        parser.add_argument("--generation", type=int, required=True)

    outcomes = commands(sub, "outcome", "Declare, observe, and review outcome evidence.", "action")
    declare = outcomes.add_parser("declare", parents=[common])
    declare.add_argument("dispatch_id")
    declare.add_argument("--completion", choices=outcome.COMPLETIONS, required=True)
    declare.add_argument("--launch-token")
    json_input(declare)
    ingest = outcomes.add_parser("ingest", parents=[common], help="Read a local worker's outcome declaration file.")
    ingest.add_argument("dispatch_id")
    outcomes.add_parser("show", parents=[common]).add_argument("dispatch_id")
    observe = outcomes.add_parser("observe", parents=[common, idempotent])
    observe.add_argument("dispatch_id")
    observe.add_argument("--item", help="Observe a single frozen outcome item.")
    observe.add_argument("--collector", help="Select a built-in collector or name a manual collector.")
    observe.add_argument("--collector-version", help="Version of a manual collector.")
    observe.add_argument("--digest")
    observe.add_argument("--error")
    json_input(observe, required=False)
    outcomes.add_parser("providers", parents=[common], help="Show the built-in provider descriptors.")
    for action in ("merge-check", "integrate"):
        merge = outcomes.add_parser(action, parents=[common])
        merge.add_argument("dispatch_ids", nargs="+", help="Git deliveries in merge order.")
        merge.add_argument("--target", required=True, help="Target Git ref.")
    review = outcomes.add_parser("review", parents=[common, idempotent])
    review.add_argument("dispatch_id")
    review.add_argument("--check", required=True)
    review.add_argument("--subject-digest", required=True)
    review.add_argument("--reviewer", required=True)
    review.add_argument("--verdict", choices=outcome.REVIEW_VERDICTS, required=True)
    review.add_argument("--notes", required=True)

    effects = commands(sub, "effect", "Plan, execute and reconcile TaskSpec effects.", "action")
    for action, help_text in (
        ("intent", "Plan an effect and open an approval gate."),
        ("execute", "Invoke an approved effect once."),
        ("readback", "Collect an independent effect observation."),
        ("reconcile", "Read provider state and settle the invocation when conclusive."),
        ("compensate", "Plan a separate compensation and open its approval gate."),
    ):
        parser = effects.add_parser(action, parents=[common], help=help_text)
        parser.add_argument("dispatch_id")
        parser.add_argument("--effect", required=True)
        parser.add_argument("--idempotency-key", required=True)
        if action in ("intent", "execute", "compensate"):
            parser.add_argument("--args-digest", help="Require this SHA-256 digest of the frozen effect params.")
        if action in ("intent", "compensate"):
            parser.add_argument("--expires-at", help="Approval expiry as an ISO 8601 timestamp with timezone.")
            parser.add_argument("--max-calls", type=int, default=1)
        if action == "compensate":
            parser.add_argument("--compensates", required=True, help="ID of the original applied effect.")
        if action in ("readback", "reconcile"):
            parser.add_argument("--audit-id", help="Optional provider audit reference.")
    event = effects.add_parser("event", parents=[common], help="Report a direct worker write.")
    event.add_argument("dispatch_id")
    event.add_argument("--effect", required=True)
    event.add_argument("--state", choices=("unmediated",), default="unmediated")
    effects.add_parser("list", parents=[common]).add_argument("dispatch_id")


def _build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--json",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Emit machine-readable JSON output.",
    )
    common.add_argument(
        "--state-dir",
        default=argparse.SUPPRESS,
        help="Override state directory (default: $MAO_STATE_DIR or ./.mao).",
    )
    common.add_argument(
        "--debug",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Re-raise unexpected OS/SQLite/internal errors with full traceback.",
    )

    idempotent = argparse.ArgumentParser(add_help=False)
    idempotent.add_argument(
        "--request-id",
        default=None,
        help="Optional idempotency key; replaying the same key and input returns the stored result.",
    )

    parser = _MaoArgumentParser(
        prog="mao",
        description="Orca-aligned headless SSH-first orchestration CLI for local agents.",
    )
    parser.add_argument("--version", action="store_true", help="Print mao version and exit.")
    parser.add_argument("--json", action="store_true", default=False, help="Emit machine-readable JSON output.")
    parser.add_argument(
        "--state-dir",
        default=None,
        help="Override state directory (default: $MAO_STATE_DIR or ./.mao).",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        default=False,
        help="Re-raise unexpected OS/SQLite/internal errors with full traceback.",
    )

    sub = parser.add_subparsers(dest="group")
    workflow_cli.add_parsers(sub, common)

    # ---- routing ----
    p_plan = sub.add_parser("plan", parents=[common], help="Rank offline routing plans.")
    p_plan.add_argument("--requirement", required=True, help="Task requirement JSON file.")
    p_plan.add_argument("--snapshot", required=True, help="Frozen registry and evidence JSON file.")
    p_plan.add_argument("--strategy-version", required=True, help="Strategy version for replay.")

    p_registry = sub.add_parser("registry", parents=[common], help="Manage routing declarations.")
    registry_sub = p_registry.add_subparsers(dest="action", required=True)
    for action in ("create", "update", "show", "list", "delete", "import", "validate", "export", "snapshot"):
        command = registry_sub.add_parser(action, parents=[common], allow_abbrev=False)
        if action in ("create", "update", "show", "list", "delete"):
            command.add_argument("kind", choices=tuple(COLLECTION))
        if action in ("show", "delete"):
            command.add_argument("key")
        if action in ("create", "update", "import", "validate"):
            command.add_argument("--file", required=True, help="Entity or site JSON file.")
        if action == "snapshot":
            command.add_argument("--wave-id", default="default")
            command.add_argument("--preflight", action="append", default=[], metavar="HOST=FILE")
            command.add_argument("--inputs", help="JSON with external measurements and evidence.")
            command.add_argument("--evidence", help="Evidence JSON exported by 'mao evidence export'.")

    p_evidence = sub.add_parser("evidence", parents=[common], help="Posterior evidence aggregation and export.")
    evidence_sub = p_evidence.add_subparsers(dest="action", required=True)

    p_ev_rec = evidence_sub.add_parser("record", parents=[common], allow_abbrev=False,
                                       help="Attribute a dispatch to a routing unit, dimension, task family and role.")
    p_ev_rec.add_argument("--dispatch", dest="dispatch_id", required=True, help="Existing dispatch ID.")
    p_ev_rec.add_argument("--unit", dest="unit_id", required=True, help="Routing unit ID.")
    p_ev_rec.add_argument("--task-family", required=True, help="Task family identifier.")
    p_ev_rec.add_argument("--role", choices=EVIDENCE_ROLES, required=True, help="Assigned role.")
    p_ev_rec.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, required=True, help="Capability or review metric.")
    p_ev_rec.add_argument("--effort", default=None, help="Effort tier (defaults to worker effort or 'default').")
    p_ev_rec.add_argument("--mode", default="default", help="Execution mode label (default: default).")
    p_ev_rec.add_argument("--deadline-seconds", type=float, default=None, help="Delivery deadline in seconds.")
    p_ev_rec.add_argument("--acceptance-version", default=None, help="Acceptance suite version tag.")
    p_ev_rec.add_argument("--difficulty", default=None, help="Task difficulty bucket.")
    p_ev_rec.add_argument("--cli-version", default=None, help="Observed CLI version tag.")
    p_ev_rec.add_argument("--notes", default="", help="Short non-sensitive attribution notes.")

    p_ev_list = evidence_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                        help="List recorded dispatch evidence attributions.")
    p_ev_list.add_argument("--unit", dest="unit_id", default=None)
    p_ev_list.add_argument("--dispatch", dest="dispatch_id", default=None)
    p_ev_list.add_argument("--task-family", default=None)
    p_ev_list.add_argument("--role", choices=EVIDENCE_ROLES, default=None)
    p_ev_list.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
    p_ev_list.add_argument("--limit", type=int, default=50)

    p_ev_stats = evidence_sub.add_parser("stats", parents=[common], allow_abbrev=False,
                                         help="Compute windowed posterior quality, compliance, delivery and resource stats.")
    p_ev_stats.add_argument("--unit", dest="unit_id", default=None)
    p_ev_stats.add_argument("--task-family", default=None)
    p_ev_stats.add_argument("--role", choices=EVIDENCE_ROLES, default=None)
    p_ev_stats.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
    p_ev_stats.add_argument("--effort", default=None)
    p_ev_stats.add_argument("--mode", default=None)
    p_ev_stats.add_argument("--acceptance-version", default=None)
    p_ev_stats.add_argument("--difficulty", default=None)
    p_ev_stats.add_argument("--cli-version", default=None)
    p_ev_stats.add_argument("--wave-id", default="default")
    p_ev_stats.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
    p_ev_stats.add_argument("--as-of", default=None, help="Reference UTC ISO timestamp for replay.")

    p_ev_export = evidence_sub.add_parser("export", parents=[common], allow_abbrev=False,
                                          help="Export Batch 3 selector-ready evidence JSON for a task family.")
    p_ev_export.add_argument("--task-family", required=True)
    p_ev_export.add_argument("--role", choices=EVIDENCE_ROLES, default=None)
    p_ev_export.add_argument("--unit", dest="unit_id", default=None)
    p_ev_export.add_argument("--mode", default=None)
    p_ev_export.add_argument("--deadline-seconds", type=float, default=None)
    p_ev_export.add_argument("--acceptance-version", default=None)
    p_ev_export.add_argument("--difficulty", default=None)
    p_ev_export.add_argument("--cli-version", default=None)
    p_ev_export.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
    p_ev_export.add_argument("--as-of", default=None, help="Reference UTC ISO timestamp for replay.")
    p_ev_export.add_argument("--measurements", default=None,
                             help="Optional node measurements JSON to include alongside evidence.")

    p_shadow = sub.add_parser("shadow", parents=[common],
                              help="Record and report shadow plan recommendation comparisons.")
    shadow_sub = p_shadow.add_subparsers(dest="action", required=True)

    p_sh_rec = shadow_sub.add_parser("record", parents=[common], allow_abbrev=False,
                                     help="Record a plan recommendation vs actual chosen assignment.")
    p_sh_rec.add_argument("--plan-file", required=True, help="JSON output from 'mao plan'.")
    p_sh_rec.add_argument("--actual-file", default=None, help="JSON describing actual chosen assignment.")
    p_sh_rec.add_argument("--actual-path", choices=VALID_PATHS, default=None, help="Actual execution path.")
    p_sh_rec.add_argument("--actual-role", action="append", default=[], metavar="ROLE=UNIT[:EFFORT]",
                          help="Actual role assignment (repeatable).")
    p_sh_rec.add_argument("--actual-frozen", action="store_true", default=False,
                          help="Coordinator also froze / did not dispatch.")
    p_sh_rec.add_argument("--task", dest="task_id", default=None, help="Optional existing task ID.")
    p_sh_rec.add_argument("--dispatch", dest="dispatch_id", default=None, help="Optional existing dispatch ID.")
    p_sh_rec.add_argument("--task-family", default=None, help="Task family label.")
    p_sh_rec.add_argument("--risk", choices=("low", "normal", "high"), default=None, help="Task risk level.")
    p_sh_rec.add_argument("--override-reason", default="", help="Rationale when differing from plan.")
    p_sh_rec.add_argument("--outcome", choices=SHADOW_OUTCOMES, default=None, help="Observed outcome if known.")
    p_sh_rec.add_argument("--outcome-notes", default="", help="Optional outcome notes.")
    p_sh_rec.add_argument("--id", dest="comparison_id", default=None, help="Explicit comparison ID.")

    p_sh_out = shadow_sub.add_parser("outcome", parents=[common], allow_abbrev=False,
                                     help="Record the final outcome on an existing shadow comparison.")
    p_sh_out.add_argument("comparison_id")
    p_sh_out.add_argument("--outcome", choices=SHADOW_OUTCOMES, required=True)
    p_sh_out.add_argument("--notes", default="")

    p_sh_show = shadow_sub.add_parser("show", parents=[common], allow_abbrev=False,
                                      help="Show a recorded shadow comparison.")
    p_sh_show.add_argument("comparison_id")

    p_sh_list = shadow_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                      help="List recorded shadow comparisons.")
    p_sh_list.add_argument("--task-family", default=None)
    p_sh_list.add_argument("--strategy-version", default=None)
    p_sh_list.add_argument("--plan-status", choices=PLAN_STATUSES, default=None)
    p_sh_list.add_argument("--outcome", choices=SHADOW_OUTCOMES, default=None)
    p_sh_list.add_argument("--disagreements-only", action="store_true", default=False)
    p_sh_list.add_argument("--limit", type=int, default=50)

    p_sh_rep = shadow_sub.add_parser("report", parents=[common], allow_abbrev=False,
                                     help="Summarize shadow hit rate, outcome breakdown and disagreements.")
    p_sh_rep.add_argument("--task-family", default=None)
    p_sh_rep.add_argument("--strategy-version", default=None)
    p_sh_rep.add_argument("--plan-status", choices=PLAN_STATUSES, default=None)
    p_sh_rep.add_argument("--outcome", choices=SHADOW_OUTCOMES, default=None)
    p_sh_rep.add_argument("--window-days", type=int, default=None)
    p_sh_rep.add_argument("--as-of", default=None)

    # ---- probe ----
    p_probe = sub.add_parser("probe", parents=[common], help="Cheap-pool drift probe planning, recording, and status.")
    probe_sub = p_probe.add_subparsers(dest="action", required=True)

    p_pr_suite = probe_sub.add_parser("suite", parents=[common], allow_abbrev=False,
                                      help="Verify and inspect a versioned probe suite without opening the DB.")
    p_pr_suite.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
    p_pr_suite.add_argument("--suite-file", default=None)
    p_pr_suite.add_argument("--expected-sha256", default=None)
    p_pr_suite.add_argument("--include-acceptance", action="store_true", default=False)

    p_pr_spec = probe_sub.add_parser("spec", parents=[common], allow_abbrev=False,
                                     help="Render the report TaskSpec for a probe case.")
    p_pr_spec.add_argument("--workspace-id", required=True)
    p_pr_spec.add_argument("--unit", dest="unit_id", required=True)
    p_pr_spec.add_argument("--effort", default="default")
    p_pr_spec.add_argument("--case", dest="case_id", required=True)
    p_pr_spec.add_argument("--probe-run", dest="probe_run_id", required=True)
    p_pr_spec.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
    p_pr_spec.add_argument("--suite-file", default=None)
    p_pr_spec.add_argument("--expected-sha256", default=None)

    p_pr_plan = probe_sub.add_parser("plan", parents=[common], allow_abbrev=False,
                                     help="Check drift probe eligibility and due cases (read-only unless --reserve).")
    p_pr_plan.add_argument("--unit", dest="unit_id", required=True)
    p_pr_plan.add_argument("--effort", default=None)
    p_pr_plan.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
    p_pr_plan.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
    p_pr_plan.add_argument("--suite-file", default=None)
    p_pr_plan.add_argument("--expected-sha256", default=None)
    p_pr_plan.add_argument("--min-interval-days", type=float, default=DEFAULT_MIN_INTERVAL_DAYS)
    p_pr_plan.add_argument("--max-cases", type=int, default=DEFAULT_MAX_CASES)
    p_pr_plan.add_argument("--case", dest="case_ids", action="append", default=None)
    p_pr_plan.add_argument("--as-of", default=None)
    p_pr_plan.add_argument("--approver", default=None)
    p_pr_plan.add_argument("--approval-reason", default=None)
    p_pr_plan.add_argument("--approval-expiry", default=None)
    p_pr_plan.add_argument("--reserve", action="store_true", default=False,
                           help="Opt-in: reserve 1 pool unit via existing pool transaction (never dispatches).")
    p_pr_plan.add_argument("--plan-id", default=None)
    p_pr_plan.add_argument("--wave-id", default="default")
    p_pr_plan.add_argument("--probe-run-id", default=None)
    p_pr_plan.add_argument("--include-acceptance", action="store_true", default=False)

    p_pr_rec = probe_sub.add_parser("record", parents=[common], allow_abbrev=False,
                                    help="Record a probe case result tied to a dispatch and evaluate drift.")
    p_pr_rec.add_argument("--dispatch", dest="dispatch_id", required=True)
    p_pr_rec.add_argument("--unit", dest="unit_id", required=True)
    p_pr_rec.add_argument("--case", dest="case_id", required=True)
    p_pr_rec.add_argument("--probe-run", dest="probe_run_id", required=True)
    p_pr_rec.add_argument("--effort", default=None)
    p_pr_rec.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
    p_pr_rec.add_argument("--suite-file", default=None)
    p_pr_rec.add_argument("--expected-sha256", default=None)
    p_pr_rec.add_argument("--approver", default=None)
    p_pr_rec.add_argument("--approval-reason", default=None)
    p_pr_rec.add_argument("--approval-expiry", default=None)
    p_pr_rec.add_argument("--notes", default="")
    p_pr_rec.add_argument("--min-drift-n", type=int, default=DEFAULT_MIN_DRIFT_N)
    p_pr_rec.add_argument("--pass-rate-drop", type=float, default=DEFAULT_PASS_RATE_DROP_THRESHOLD)
    p_pr_rec.add_argument("--beta-l-drop", type=float, default=DEFAULT_BETA_L_DROP_THRESHOLD)

    p_pr_st = probe_sub.add_parser("status", parents=[common], allow_abbrev=False,
                                   help="Show probe baselines and stale freeze status.")
    p_pr_st.add_argument("--unit", dest="unit_id", default=None)
    p_pr_st.add_argument("--effort", default=None)
    p_pr_st.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
    p_pr_st.add_argument("--suite-version", default=None)
    p_pr_st.add_argument("--stale-only", action="store_true", default=False)

    p_pr_ls = probe_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                   help="List recorded probe results.")
    p_pr_ls.add_argument("--unit", dest="unit_id", default=None)
    p_pr_ls.add_argument("--probe-run", dest="probe_run_id", default=None)
    p_pr_ls.add_argument("--suite-version", default=None)
    p_pr_ls.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
    p_pr_ls.add_argument("--limit", type=int, default=50)

    p_pr_rst = probe_sub.add_parser("reset-baseline", parents=[common], allow_abbrev=False,
                                    help="Explicitly reset a probe baseline and clear stale freeze with audit trail.")
    p_pr_rst.add_argument("--unit", dest="unit_id", required=True)
    p_pr_rst.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, required=True)
    p_pr_rst.add_argument("--reason", required=True)
    p_pr_rst.add_argument("--effort", default="default")
    p_pr_rst.add_argument("--suite-version", default=DEFAULT_SUITE_VERSION)
    p_pr_rst.add_argument("--actor", default="coordinator")
    p_pr_rst.add_argument("--from-run", dest="from_run_id", default=None)
    p_pr_rst.add_argument("--clear-baseline", action="store_true", default=False)

    p_pr_ev = probe_sub.add_parser("events", parents=[common], allow_abbrev=False,
                                   help="List drift freeze, recovery, and baseline reset audit events.")
    p_pr_ev.add_argument("--unit", dest="unit_id", default=None)
    p_pr_ev.add_argument("--dimension", choices=EVIDENCE_DIMENSIONS, default=None)
    p_pr_ev.add_argument("--suite-version", default=None)
    p_pr_ev.add_argument("--limit", type=int, default=50)

    # ---- worktree ----
    p_wt = sub.add_parser("worktree", parents=[common], help="Manage opt-in local Git worktree write isolation.")
    wt_sub = p_wt.add_subparsers(dest="action", required=True)

    p_wt_cr = wt_sub.add_parser("create", parents=[common], allow_abbrev=False,
                                help="Create an isolated local git worktree at an explicit path and branch.")
    p_wt_cr.add_argument("--repo", dest="repo_path", required=True, help="Local git repository path.")
    p_wt_cr.add_argument("--path", dest="dest_path", required=True, help="Destination worktree path outside repo.")
    p_wt_cr.add_argument("--branch", required=True, help="Git branch name for this worktree.")
    p_wt_cr.add_argument("--base", dest="base_ref", default="HEAD", help="Base ref/commit (default: HEAD).")
    p_wt_cr.add_argument("--existing-branch", action="store_true", default=False,
                         help="Check out an existing local branch instead of creating a new one.")
    p_wt_cr.add_argument("--id", dest="worktree_id", default=None, help="Explicit worktree ID.")
    p_wt_cr.add_argument("--host", default="local", help="Host (local only).")

    p_wt_ls = wt_sub.add_parser("list", parents=[common], allow_abbrev=False,
                                help="List registered worktrees.")
    p_wt_ls.add_argument("--status", choices=WORKTREE_STATUSES, default=None)
    p_wt_ls.add_argument("--repo", dest="repo_path", default=None)

    p_wt_sh = wt_sub.add_parser("show", parents=[common], allow_abbrev=False,
                                help="Show details and active/stale writer claims for a worktree.")
    p_wt_sh.add_argument("worktree_id")

    p_wt_cl = wt_sub.add_parser("claim", parents=[common], allow_abbrev=False,
                                help="Atomically claim single-writer ownership of a worktree.")
    p_wt_cl.add_argument("worktree_id")
    p_wt_cl.add_argument("--task", dest="task_id", default=None)
    p_wt_cl.add_argument("--dispatch", dest="dispatch_id", default=None)
    p_wt_cl.add_argument("--principal", dest="principal_id", default=None)

    p_wt_rl = wt_sub.add_parser("release", parents=[common], allow_abbrev=False,
                                help="Release a worktree writer claim (matching owner or explicit --stale).")
    p_wt_rl.add_argument("worktree_id")
    p_wt_rl.add_argument("--task", dest="task_id", default=None)
    p_wt_rl.add_argument("--dispatch", dest="dispatch_id", default=None)
    p_wt_rl.add_argument("--principal", dest="principal_id", default=None)
    p_wt_rl.add_argument("--stale", dest="release_stale", action="store_true", default=False)
    p_wt_rl.add_argument("--reason", default="")

    p_wt_st = wt_sub.add_parser("mark-stale", parents=[common], allow_abbrev=False,
                                help="Explicitly mark a worktree and any active claim stale.")
    p_wt_st.add_argument("worktree_id")
    p_wt_st.add_argument("--reason", required=True)

    p_wt_ret = wt_sub.add_parser("retain", parents=[common], allow_abbrev=False,
                                 help="Protect a worktree from removal (or clear retention with --clear).")
    p_wt_ret.add_argument("worktree_id")
    p_wt_ret.add_argument("--reason", default="")
    p_wt_ret.add_argument("--clear", action="store_true", default=False)

    p_wt_rm = wt_sub.add_parser("remove", parents=[common], allow_abbrev=False,
                                help="Remove a clean, unclaimed local worktree (retains branch; requires --confirm).")
    p_wt_rm.add_argument("worktree_id")
    p_wt_rm.add_argument("--confirm", action="store_true", default=False,
                         help="Required explicit confirmation to remove the worktree directory.")

    p_wt_rec = wt_sub.add_parser("reconcile", parents=[common], allow_abbrev=False,
                                 help="Inspect Git and disk state to recover partial create/remove worktree states.")
    p_wt_rec.add_argument("worktree_id")

    p_preflight = sub.add_parser("preflight", parents=[common], help="Probe local agent CLIs.")
    p_preflight.add_argument("--refresh", action="store_true", help="Bypass the cached probes.")
    p_preflight.add_argument(
        "--ttl", type=float, default=DEFAULT_TTL, help="Cache lifetime in seconds (default: 300)."
    )

    p_ledger = sub.add_parser("ledger", parents=[common], help="Record and query failure signals.")
    ledger_sub = p_ledger.add_subparsers(dest="action", required=True)
    for action in ("record", "list"):
        p_entry = ledger_sub.add_parser(action, parents=[common])
        p_entry.add_argument(
            "--class", dest="failure_class", choices=FAILURE_CLASSES, required=action == "record"
        )
        p_entry.add_argument("--dispatch", dest="dispatch_id", help="Existing dispatch ID.")
        if action == "record":
            p_entry.add_argument("--reason", required=True, help="Short, non-sensitive evidence.")
        else:
            p_entry.add_argument("--limit", type=int, default=50, help="Newest entries (default: 50).")

    p_contract = sub.add_parser("contract", parents=[common], help="Independent acceptance checks.")
    contract_sub = p_contract.add_subparsers(dest="action", required=True)
    for action in ("create", "show", "list", "verify", "recheck"):
        command = contract_sub.add_parser(action, parents=[common], allow_abbrev=False)
        if action in ("create", "list"):
            command.add_argument("--task", dest="task_id", help="Existing task ID.")
        else:
            command.add_argument("contract_id")
        if action in ("create", "list", "verify"):
            command.add_argument("--dispatch", dest="dispatch_id", help="Existing dispatch ID.")
        if action == "create":
            command.add_argument("--id", dest="contract_id", help="Defaults to a generated ID.")
            command.add_argument("--root", required=True, help="Local repo or task directory.")
            command.add_argument("--spec-file", required=True, help="Trusted JSON checks to run now.")
            command.add_argument("--supersedes", help="Previous contract ID for the same task.")

    p_pool = sub.add_parser("pool", parents=[common], help="Manage shared quota pools.")
    pool_sub = p_pool.add_subparsers(dest="action", required=True)
    p_create = pool_sub.add_parser("create", parents=[common], help="Create a quota pool.")
    p_create.add_argument("--id", dest="pool_id", required=True)
    p_create.add_argument("--max-lanes", type=int, required=True)
    p_create.add_argument("--per-wave-cap", type=int, help="Maximum cumulative units per wave.")
    p_create.add_argument("--scarcity", default="low")
    p_create.add_argument("--reserve-floor", type=int, default=0)
    pool_sub.add_parser("list", parents=[common], help="List pools and active lane counts.")
    for action in ("show", "reserve", "release", "cooldown"):
        p_action = pool_sub.add_parser(action, parents=[common])
        p_action.add_argument("pool_id")
        if action in ("reserve", "release"):
            p_action.add_argument("--plan-id", required=True)
        if action == "reserve":
            p_action.add_argument("--units", type=int, default=1, help="Lanes to reserve (default: 1).")
            p_action.add_argument("--wave-id", default="default", help="Wave name (default: default).")
            p_action.add_argument("--adjudication", action="store_true", help="Allow use of the reserve floor.")
        if action == "cooldown":
            p_action.add_argument("--seconds", required=True, type=int, help="Set cooldown, 0 to clear.")

    # ---- run ----
    p_run = sub.add_parser("run", parents=[common], help="Manage orchestration runs.")
    run_sub = p_run.add_subparsers(dest="action", required=True)

    p_run_create = run_sub.add_parser(
        "create", parents=[common, idempotent], help="Create a new orchestration run."
    )
    p_run_create.add_argument("--name", required=True, help="Human-readable run name.")
    p_run_create.add_argument("--objective", default="", help="High-level objective for the run.")
    p_run_create.add_argument("--id", dest="run_id", default=None, help="Explicit run ID.")

    p_run_list = run_sub.add_parser("list", parents=[common], help="List orchestration runs.")
    p_run_list.add_argument("--status", choices=RUN_STATUSES, default=None, help="Filter by run status.")

    p_run_show = run_sub.add_parser("show", parents=[common], help="Show run summary and tasks.")
    p_run_show.add_argument("run_id", help="Run ID.")

    p_run_stop = run_sub.add_parser("stop", parents=[common], help="Stop a run.")
    p_run_stop.add_argument("run_id", help="Run ID.")
    p_run_stop.add_argument(
        "--stop-workers",
        action="store_true",
        help="Also stop all active workers belonging to this run.",
    )

    p_run_complete = run_sub.add_parser("complete", parents=[common], help="Mark a run completed.")
    p_run_complete.add_argument("run_id", help="Run ID.")
    p_run_complete.add_argument(
        "--force",
        action="store_true",
        default=False,
        help="Complete even if unfinished tasks remain (active workers are still rejected).",
    )

    p_run_resume = run_sub.add_parser("resume", parents=[common], help="Resume a stopped run.")
    p_run_resume.add_argument("run_id", help="Run ID.")

    # ---- task ----
    p_task = sub.add_parser("task", parents=[common], help="Manage tasks and DAG dependencies.")
    task_sub = p_task.add_subparsers(dest="action", required=True)

    p_task_create = task_sub.add_parser(
        "create", parents=[common, idempotent], help="Create a task in a run."
    )
    p_task_create.add_argument("--run", dest="run_id", required=True, help="Parent run ID.")
    p_task_create.add_argument("--slug", required=True, help="Short slug (used in dispatch IDs).")
    p_task_create.add_argument("--brief", required=True, help="Path to the written task brief file.")
    p_task_create.add_argument("--title", default=None, help="Task title (defaults to slug).")
    p_task_create.add_argument("--task-dir", default=None, help="Task directory (defaults to brief's directory).")
    p_task_create.add_argument("--result-file", default=None, help="Expected deliverable file path.")
    p_task_create.add_argument(
        "--depends-on",
        action="append",
        default=[],
        help="Upstream task ID(s) required before this task becomes ready (repeatable or comma-separated).",
    )
    p_task_create.add_argument("--id", dest="task_id", default=None, help="Explicit task ID.")
    p_task_create.add_argument(
        "--remote",
        action="store_true",
        default=False,
        help="Treat --brief, --task-dir, and --result-file as remote host paths without local cwd/tilde canonicalization.",
    )

    p_task_dep = task_sub.add_parser("add-dep", parents=[common], help="Add a DAG dependency between tasks.")
    p_task_dep.add_argument("task_id", help="Downstream task ID.")
    p_task_dep.add_argument("--depends-on", required=True, help="Upstream task ID.")

    p_task_list = task_sub.add_parser("list", parents=[common], help="List tasks.")
    p_task_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_task_list.add_argument("--status", choices=TASK_STATUSES, default=None, help="Filter by task status.")

    p_task_show = task_sub.add_parser("show", parents=[common], help="Show full task details.")
    p_task_show.add_argument("task_id", help="Task ID.")

    p_task_ready = task_sub.add_parser("ready", parents=[common], help="List tasks currently ready to dispatch.")
    p_task_ready.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")

    p_task_dag = task_sub.add_parser("dag", parents=[common], help="Show task DAG edges and topological order.")
    p_task_dag.add_argument("run_id_pos", nargs="?", default=None, help="Run ID.")
    p_task_dag.add_argument("--run", dest="run_id", default=None, help="Run ID.")

    p_task_reopen = task_sub.add_parser(
        "reopen",
        parents=[common],
        help="Explicitly reopen a failed/circuit-broken/completed task for a fresh retry series.",
    )
    p_task_reopen.add_argument("task_id", help="Task ID.")
    p_task_reopen.add_argument("--notes", default="", help="Reason for reopening.")
    p_task_reopen.add_argument("--by", dest="reopened_by", default="coordinator", help="Actor reopening task.")
    p_task_reopen.add_argument(
        "--cascade",
        action="store_true",
        default=False,
        help="Also reopen/demote completed or failed downstream dependents back to pending (active dependents are still rejected).",
    )

    p_task_note = task_sub.add_parser(
        "note",
        parents=[common],
        help="Record a passive, non-mailed progress note on a task's active dispatch.",
    )
    p_task_note.add_argument("task_id", nargs="?", default=None, help="Task ID (defaults to $MAO_TASK_ID).")
    p_task_note.add_argument("--note", default=None, help="Concise live progress note.")
    p_task_note.add_argument("--note-file", default=None, help="Read progress note from a UTF-8 file.")

    _add_outcome_parsers(sub, task_sub, common, idempotent)

    # ---- dispatch ----
    p_disp = sub.add_parser("dispatch", parents=[common], help="Inspect or create task dispatches.")
    disp_sub = p_disp.add_subparsers(dest="action", required=True)

    p_disp_create = disp_sub.add_parser(
        "create", parents=[common, idempotent], help="Freeze a dispatch attempt for a ready task with a TaskSpec and workspace."
    )
    p_disp_create.add_argument("--task", dest="task_id", required=True, help="Task ID.")
    p_disp_create.add_argument("--retry-of", default=None, help="Previous dispatch ID being retried.")
    p_disp_create.add_argument("--changes", default="", help="Summary of what changed since prior attempt.")
    p_disp_create.add_argument("--spec-version", type=int, help="TaskSpec version (defaults to latest for a new dispatch).")
    p_disp_create.add_argument("--workspace-id", help="Registered workspace ID (defaults to the TaskSpec workspace reference).")
    p_disp_create.add_argument("--dispatch-id", default=None, help="Explicit dispatch ID.")

    p_disp_list = disp_sub.add_parser("list", parents=[common], help="List dispatches.")
    p_disp_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_disp_list.add_argument("--task", dest="task_id", default=None, help="Filter by task ID.")

    p_disp_show = disp_sub.add_parser("show", parents=[common], help="Show dispatch details and retry chain.")
    p_disp_show.add_argument("dispatch_id", help="Dispatch ID.")

    p_disp_note = disp_sub.add_parser(
        "note",
        parents=[common],
        help="Record a passive, non-mailed progress note on an active dispatch.",
    )
    p_disp_note.add_argument(
        "dispatch_id", nargs="?", default=None, help="Dispatch ID (defaults to $MAO_DISPATCH_ID)."
    )
    p_disp_note.add_argument("--note", default=None, help="Concise live progress note.")
    p_disp_note.add_argument("--note-file", default=None, help="Read progress note from a UTF-8 file.")

    p_disp_ssh = disp_sub.add_parser("ssh", parents=[common], allow_abbrev=False,
                                    help="Launch a report task on an SSH execution host.")
    p_disp_ssh.add_argument("--task", dest="task_id", required=True)
    p_disp_ssh.add_argument("--host", required=True)
    p_disp_ssh.add_argument("--remote-root", required=True)
    p_disp_ssh.add_argument("--remote-mao", default="mao")
    p_disp_ssh.add_argument("--request-id", required=True)
    p_disp_ssh.add_argument("--agent", choices=("claude", "agy", "codex"), required=True)
    p_disp_ssh.add_argument("--spec-version", type=int)
    p_disp_ssh.add_argument("--model")
    p_disp_ssh.add_argument("--effort")
    p_disp_ssh.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_SEC)

    p_disp_report = disp_sub.add_parser("report", parents=[common], allow_abbrev=False,
                                       help="Read an independently observed SSH report.")
    p_disp_report.add_argument("dispatch_id")

    p_disp_executor = disp_sub.add_parser("ssh-executor", parents=[common], allow_abbrev=False,
                                         help="Serve an internal managed SSH request on the execution host.")
    p_disp_executor.add_argument("--remote-root", required=True)

    p_disp_finish = disp_sub.add_parser(
        "finish", parents=[common], allow_abbrev=False,
        help="Accept a dispatch with its current seal, release its claim, and advance the DAG.",
    )
    p_disp_finish.add_argument("dispatch_id", help="Dispatch ID to accept.")
    p_disp_finish.add_argument("--notes", required=True, help="Independent verification notes.")
    p_disp_finish.add_argument("--seal", required=True, help="Current candidate_seal from outcome show.")

    p_disp_reject = disp_sub.add_parser(
        "reject", parents=[common], allow_abbrev=False, help="Reject a dispatch and release its workspace.",
    )
    p_disp_reject.add_argument("dispatch_id")
    p_disp_reject.add_argument("--reason", required=True)
    p_disp_reject.add_argument("--by", default=DEFAULT_COORDINATOR_RECIPIENT, dest="actor")

    p_disp_quick = disp_sub.add_parser(
        "quick", parents=[common, idempotent], allow_abbrev=False,
        help="Tier 1 fast path: create run/task/report spec/workspace and start a local worker in one step.",
    )
    p_disp_quick.add_argument("--agent", choices=("claude", "agy", "codex"), required=True, help="Managed agent adapter.")
    quick_input = p_disp_quick.add_mutually_exclusive_group(required=True)
    quick_input.add_argument("--brief", default=None, help="Path to an existing task brief file.")
    quick_input.add_argument("--prompt", default=None, help="Inline task prompt written to TASK.md.")
    p_disp_quick.add_argument("--dir", dest="task_dir", default=None, help="Task directory (isolated writable root).")
    p_disp_quick.add_argument("--result-file", default=None, help="Deliverable path inside the task directory (default: result.md).")
    p_disp_quick.add_argument("--slug", default=None, help="Short slug for task and dispatch IDs.")
    p_disp_quick.add_argument("--run", dest="run_id", default=None, help="Existing active run ID (creates a new run if omitted).")
    p_disp_quick.add_argument(
        "--protocol", dest="protocol_mode", choices=PROTOCOL_MODES, default="minimal",
        help="Worker protocol mode (default: minimal for Tier 1 quick reports).",
    )
    p_disp_quick.add_argument("--model", default=None, help="Model override for adapter.")
    p_disp_quick.add_argument("--effort", default=None, help="Reasoning effort level for adapter.")
    p_disp_quick.add_argument("--permission-mode", default=None, help="Adapter permission/execution mode.")
    p_disp_quick.add_argument("--sandbox", choices=CODEX_SANDBOX_MODES, default=None, help="Codex sandbox mode.")
    p_disp_quick.add_argument("--binary", default=None, help="Executable name or path for the adapter.")
    p_disp_quick.add_argument("--prompt-prefix", default=None, help="Optional prefix prepended to the worker prompt.")
    p_disp_quick.add_argument("--timeout", dest="timeout_sec", type=int, default=DEFAULT_TIMEOUT_SEC)
    p_disp_quick.add_argument("--stall-timeout", dest="stall_timeout_sec", type=int, default=DEFAULT_STALL_TIMEOUT_SEC)
    p_disp_quick.add_argument("--wait", action="store_true", default=False, help="Wait for worker exit and ingest/observe outcome.")
    p_disp_quick.add_argument("--dry-run", action="store_true", default=False, help="Validate and print launch spec without mutating state.")

    p_disp_accept = disp_sub.add_parser(
        "accept", parents=[common], allow_abbrev=False,
        help="Tier 1 fast path: ingest, observe, record review pass, and finish a dispatch in one step.",
    )
    p_disp_accept.add_argument("dispatch_id", help="Dispatch ID to accept.")
    p_disp_accept.add_argument("--notes", required=True, help="Independent verification notes.")
    p_disp_accept.add_argument("--reviewer", default=DEFAULT_COORDINATOR_RECIPIENT, help="Independent reviewer identity.")
    p_disp_accept.add_argument("--check", default="review", help="Required TaskSpec check ID (default: review).")
    p_disp_accept.add_argument("--contract", dest="contract_id", default=None, help="Optional verified acceptance contract ID to bridge.")

    # ---- worker ----
    p_wrk = sub.add_parser("worker", parents=[common], help="Launch and supervise headless agent workers.")
    wrk_sub = p_wrk.add_subparsers(dest="action", required=True)

    p_wrk_start = wrk_sub.add_parser(
        "start", parents=[common, idempotent], allow_abbrev=False,
        help="Dispatch and launch a headless worker."
    )
    p_wrk_start.add_argument("--task", dest="task_id", required=True, help="Task ID to execute.")
    p_wrk_start.add_argument("--agent", choices=ADAPTER_NAMES, required=True, help="Agent adapter.")
    p_wrk_start.add_argument("--workdir", default=None, help="Registered workspace directory (defaults to its root).")
    p_wrk_start.add_argument("--model", default=None, help="Model override for adapter.")
    p_wrk_start.add_argument("--effort", default=None, help="Reasoning effort level for adapter.")
    p_wrk_start.add_argument("--permission-mode", default=None, help="Adapter permission/execution mode.")
    p_wrk_start.add_argument("--sandbox", choices=CODEX_SANDBOX_MODES, help="Codex sandbox mode.")
    p_wrk_start.add_argument(
        "--allowed-tools",
        action="append",
        default=None,
        help="Explicitly allowed tools (repeatable or comma-separated).",
    )
    p_wrk_start.add_argument(
        "--disallowed-tools",
        action="append",
        default=None,
        help="Explicitly disallowed tools (repeatable or comma-separated).",
    )
    p_wrk_start.add_argument(
        "--allow-interactive-tools",
        action="store_true",
        default=False,
        help=(
            "Omit default interactive/shell tool restrictions (--disallowedTools on claude, --sandbox on agy). "
            "On claude under default --permission-mode dontAsk, unlisted tools such as Bash remain denied "
            "unless also granted via --allowed-tools (e.g. Read,Glob,Grep,Edit,Write,Bash) or a looser --permission-mode."
        ),
    )
    p_wrk_start.add_argument(
        "--timeout",
        dest="timeout_sec",
        type=int,
        default=DEFAULT_TIMEOUT_SEC,
        help=f"Hard timeout in seconds (default: {DEFAULT_TIMEOUT_SEC}).",
    )
    p_wrk_start.add_argument(
        "--stall-timeout",
        dest="stall_timeout_sec",
        type=int,
        default=DEFAULT_STALL_TIMEOUT_SEC,
        help=f"Stall detection threshold in seconds (default: {DEFAULT_STALL_TIMEOUT_SEC}).",
    )
    p_wrk_start.add_argument("--log-file", default=None, help="Override worker log file path.")
    p_wrk_start.add_argument("--result-file", default=None, help="Override watched deliverable file path.")
    p_wrk_start.add_argument("--retry-of", default=None, help="Prior dispatch ID being retried.")
    p_wrk_start.add_argument("--changes", default="", help="Summary of changes since prior attempt.")
    p_wrk_start.add_argument("--dispatch-id", default=None, help="Explicit dispatch ID.")
    p_wrk_start.add_argument("--spec-version", type=int, help="Frozen TaskSpec version to dispatch.")
    p_wrk_start.add_argument("--workspace-id", help="Registered workspace ID (defaults to the TaskSpec workspace reference).")
    p_wrk_start.add_argument("--binary", default=None, help="Executable name or path for an owned adapter.")
    p_wrk_start.add_argument(
        "--prompt-prefix",
        default=None,
        help="Optional prefix prepended to the worker prompt (e.g. '/boost' or '/spawn' as the first token).",
    )
    p_wrk_start.add_argument(
        "--protocol",
        dest="protocol_mode",
        choices=PROTOCOL_MODES,
        default="standard",
        help="Worker completion protocol mode (standard, combined, or minimal).",
    )
    p_wrk_start.add_argument(
        "--cmd",
        action="append",
        default=None,
        help="Command token(s) for generic adapter (repeatable; or pass after '--').",
    )
    p_wrk_start.add_argument("--wait", action="store_true", default=False, help="Wait for worker exit.")
    p_wrk_start.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Render and print the launch command without mutating state or executing.",
    )
    p_wrk_start.add_argument(
        "extra_cmd",
        nargs=argparse.REMAINDER,
        help="Optional command tokens for generic adapter (pass after '--').",
    )

    p_wrk_list = wrk_sub.add_parser("list", parents=[common], help="List workers.")
    p_wrk_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_wrk_list.add_argument("--status", choices=WORKER_STATUSES, default=None, help="Filter by worker status.")

    p_wrk_status = wrk_sub.add_parser("status", parents=[common], help="Inspect live worker status and heartbeat.")
    p_wrk_status.add_argument("target", help="Worker ID or dispatch ID.")

    p_wrk_read = wrk_sub.add_parser("read", parents=[common], help="Read worker log tail or cursor page and result file stats.")
    p_wrk_read.add_argument("target", help="Worker ID or dispatch ID.")
    p_wrk_read.add_argument("--tail", type=int, default=80, help="Number of trailing log lines (default: 80).")
    p_wrk_read.add_argument("--cursor", type=int, default=None, help="Byte offset to read incrementally from.")
    p_wrk_read.add_argument("--max-bytes", type=int, default=65536, help="Maximum bytes to read in cursor mode (default: 65536).")

    p_wrk_stop = wrk_sub.add_parser(
        "stop",
        parents=[common],
        help="Stop a worker on its execution host.",
    )
    p_wrk_stop.add_argument("target", help="Worker ID or dispatch ID.")
    p_wrk_stop.add_argument("--reason", default="Stopped by coordinator", help="Reason for stopping.")

    p_wrk_abandon = wrk_sub.add_parser(
        "abandon",
        parents=[common],
        help="Fence a local worker while leaving its process running.",
    )
    p_wrk_abandon.add_argument("target", help="Worker ID or dispatch ID.")
    p_wrk_abandon.add_argument("--reason", default="Abandoned by coordinator", help="Reason for abandoning.")

    p_wrk_release = wrk_sub.add_parser("release", parents=[common], help="Release a worker after confirmed exit and dispatch settlement.")
    p_wrk_release.add_argument("target", help="Worker ID or dispatch ID.")
    # ---- msg ----
    p_msg = sub.add_parser("msg", parents=[common], help="Send, ask, reply, list, and acknowledge typed inbox messages.")
    msg_sub = p_msg.add_subparsers(dest="action", required=True)

    p_msg_send = msg_sub.add_parser(
        "send", parents=[common, idempotent], help="Send a typed message to an inbox."
    )
    p_msg_send.add_argument("--run", dest="run_id", default=None, help="Run ID (defaults to $MAO_RUN_ID).")
    p_msg_send.add_argument("--kind", choices=MESSAGE_KINDS, required=True, help="Message kind.")
    p_msg_send.add_argument(
        "--to",
        dest="recipient",
        default=DEFAULT_COORDINATOR_RECIPIENT,
        help="Recipient (default: coordinator).",
    )
    p_msg_send.add_argument("--from", dest="sender", default=None, help="Sender handle (defaults to $MAO_DISPATCH_ID or coordinator).")
    p_msg_send.add_argument("--task", dest="task_id", default=None, help="Associated task ID.")
    p_msg_send.add_argument("--dispatch", dest="dispatch_id", default=None, help="Associated dispatch ID.")
    p_msg_send.add_argument("--subject", default="", help="Short message subject.")
    p_msg_send.add_argument("--body", default=None, help="Message body.")
    p_msg_send.add_argument("--body-file", default=None, help="Read message body from a UTF-8 file.")
    p_msg_send.add_argument("--payload", default=None, help="Optional JSON object payload.")
    p_msg_send.add_argument("--thread-id", default=None, help="Optional conversation thread ID.")
    p_msg_send.add_argument("--reply-to", default=None, help="Optional parent message ID.")

    p_msg_list = msg_sub.add_parser("list", parents=[common], help="List inbox messages.")
    p_msg_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_msg_list.add_argument("--to", dest="recipient", default=None, help="Filter by recipient.")
    p_msg_list.add_argument("--kind", action="append", default=None, help="Filter by kind (repeatable/CSV).")
    p_msg_list.add_argument("--unacked-only", action="store_true", default=False, help="Show only unacked messages.")
    p_msg_list.add_argument("--limit", type=int, default=None, help="Maximum messages to return.")

    p_msg_ack = msg_sub.add_parser("ack", parents=[common], help="Acknowledge one or more message IDs.")
    p_msg_ack.add_argument("message_ids", nargs="+", help="Message ID(s) to acknowledge.")
    p_msg_ack.add_argument("--by", dest="acked_by", default="coordinator", help="Actor acknowledging messages.")

    p_msg_ask = msg_sub.add_parser(
        "ask",
        parents=[common, idempotent],
        help="Ask a tracked question (or resume waiting for an existing question).",
    )
    p_msg_ask.add_argument("--run", dest="run_id", default=None, help="Run ID (defaults to $MAO_RUN_ID).")
    p_msg_ask.add_argument("--task", dest="task_id", default=None, help="Task ID (defaults to $MAO_TASK_ID).")
    p_msg_ask.add_argument("--dispatch", dest="dispatch_id", default=None, help="Dispatch ID (defaults to $MAO_DISPATCH_ID).")
    p_msg_ask.add_argument("--from", dest="asker", default=None, help="Asker handle (defaults to dispatch ID or 'worker').")
    p_msg_ask.add_argument("--to", dest="recipient", default=DEFAULT_COORDINATOR_RECIPIENT, help="Recipient (default: coordinator).")
    p_msg_ask.add_argument("--question", default=None, help="Question text.")
    p_msg_ask.add_argument("--question-file", default=None, help="Read question text from a UTF-8 file.")
    p_msg_ask.add_argument("--options", default=None, help="Optional suggested answers (CSV or JSON array).")
    p_msg_ask.add_argument("--resume", default=None, help="Resume waiting on an existing question or message ID.")
    p_msg_ask.add_argument("--wait", action="store_true", default=False, help="Wait until the question is answered or closed.")
    p_msg_ask.add_argument("--timeout", type=float, default=60.0, help="Wait timeout in seconds (default: 60).")
    p_msg_ask.add_argument("--poll-interval", type=float, default=0.25, help="Polling interval in seconds (default: 0.25).")

    p_msg_reply = msg_sub.add_parser("reply", parents=[common], help="Reply to a tracked question.")
    p_msg_reply.add_argument("question_id", help="Question ID or original question message ID.")
    p_msg_reply.add_argument("--body", default=None, help="Answer text.")
    p_msg_reply.add_argument("--body-file", default=None, help="Read answer text from a UTF-8 file.")
    p_msg_reply.add_argument("--by", dest="answered_by", default="coordinator", help="Actor answering question.")

    p_msg_questions = msg_sub.add_parser("questions", parents=[common], help="List tracked questions.")
    p_msg_questions.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_msg_questions.add_argument("--dispatch", dest="dispatch_id", default=None, help="Filter by dispatch ID.")
    p_msg_questions.add_argument("--status", choices=QUESTION_STATUSES, default=None, help="Filter by question status.")

    # ---- check ----
    p_check = sub.add_parser("check", parents=[common], help="Check and acknowledge inbox events (with optional wait).")
    p_check.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_check.add_argument(
        "--to",
        dest="recipient",
        default=DEFAULT_COORDINATOR_RECIPIENT,
        help="Inbox recipient (default: coordinator).",
    )
    p_check.add_argument(
        "--types",
        action="append",
        default=None,
        help="Message kinds to return (repeatable/CSV; heartbeats excluded by default).",
    )
    p_check.add_argument(
        "--ack",
        action="append",
        default=[],
        help="Delivery/message ID(s) from prior check to acknowledge (repeatable/CSV).",
    )
    p_check.add_argument(
        "--auto-ack",
        action="store_true",
        default=False,
        help="Immediately acknowledge all messages returned by this check.",
    )
    p_check.add_argument(
        "--include-heartbeats",
        action="store_true",
        default=False,
        help="Include heartbeat messages when --types is not set.",
    )
    p_check.add_argument("--wait", action="store_true", default=False, help="Block until a matching event arrives.")
    p_check.add_argument("--timeout", type=float, default=60.0, help="Wait timeout in seconds (default: 60).")
    p_check.add_argument(
        "--poll-interval",
        type=float,
        default=0.25,
        help="Polling interval in seconds when waiting (default: 0.25).",
    )
    p_check.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of unacked messages to return.",
    )

    # ---- gate ----
    p_gate = sub.add_parser("gate", parents=[common], help="Manage decision gates that block tasks.")
    gate_sub = p_gate.add_subparsers(dest="action", required=True)

    p_gate_create = gate_sub.add_parser(
        "create", parents=[common, idempotent], help="Create an open gate blocking a task."
    )
    p_gate_create.add_argument("--task", dest="task_id", required=True, help="Task ID to block.")
    p_gate_create.add_argument("--question", required=True, help="Decision prompt for coordinator/user.")
    p_gate_create.add_argument(
        "--options",
        default=None,
        help="Allowed resolution choices as CSV or JSON array (e.g. 'approve,reject').",
    )
    p_gate_create.add_argument(
        "--category",
        choices=GATE_CATEGORIES,
        default="direction",
        help="Decision gate category (default: direction).",
    )
    p_gate_create.add_argument("--id", dest="gate_id", default=None, help="Explicit gate ID.")

    p_gate_list = gate_sub.add_parser("list", parents=[common], help="List decision gates.")
    p_gate_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_gate_list.add_argument("--task", dest="task_id", default=None, help="Filter by task ID.")
    p_gate_list.add_argument("--status", choices=GATE_STATUSES, default=None, help="Filter by gate status.")

    p_gate_show = gate_sub.add_parser("show", parents=[common], help="Show details of a decision gate.")
    p_gate_show.add_argument("gate_id", help="Gate ID.")

    p_gate_resolve = gate_sub.add_parser("resolve", parents=[common], help="Resolve an open decision gate.")
    p_gate_resolve.add_argument("gate_id", help="Gate ID.")
    p_gate_resolve.add_argument("--resolution", required=True, help="Recorded decision choice.")
    p_gate_resolve.add_argument("--by", dest="resolved_by", default="coordinator", help="Actor resolving gate.")
    p_gate_resolve.add_argument("--notes", default="", help="Optional decision rationale.")
    p_gate_resolve.add_argument(
        "--allow-custom",
        action="store_true",
        default=False,
        help="Allow a resolution outside the predefined --options list.",
    )

    # ---- receipt ----
    p_rcpt = sub.add_parser("receipt", parents=[common], help="Record, ingest, and inspect worker receipt claims.")
    rcpt_sub = p_rcpt.add_subparsers(dest="action", required=True)

    p_rcpt_record = rcpt_sub.add_parser(
        "record", parents=[common, idempotent], help="Record a standardized worker_done receipt."
    )
    p_rcpt_record.add_argument("--dispatch", dest="dispatch_id", default=None, help="Dispatch ID (defaults to $MAO_DISPATCH_ID).")
    p_rcpt_record.add_argument("--outcome", choices=RECEIPT_OUTCOMES, required=True, help="Dispatch outcome.")
    p_rcpt_record.add_argument("--summary", default=None, help="Short summary of work done.")
    p_rcpt_record.add_argument("--summary-file", default=None, help="Read summary text from a UTF-8 file.")
    p_rcpt_record.add_argument(
        "--files-changed",
        action="append",
        default=[],
        help="Created/modified files (repeatable or comma-separated).",
    )
    p_rcpt_record.add_argument("--remaining", default="", help="Remaining work or follow-ups.")
    p_rcpt_record.add_argument(
        "--launch-token",
        dest="launch_token",
        default=None,
        help="Optional launch token (defaults to $MAO_LAUNCH_TOKEN when matching dispatch).",
    )
    p_rcpt_record.add_argument(
        "--write-file",
        default=None,
        help="Optional path to also write a Markdown (.md) or JSON (.json) receipt file.",
    )

    p_rcpt_ingest = rcpt_sub.add_parser("ingest", parents=[common], help="Ingest a JSON receipt file written by a worker.")
    p_rcpt_ingest.add_argument("--dispatch", dest="dispatch_id", required=True, help="Expected dispatch ID.")
    p_rcpt_ingest.add_argument("--file", dest="file_path", required=True, help="Path to receipt JSON file.")

    p_rcpt_show = rcpt_sub.add_parser("show", parents=[common], help="Show completion receipt for a dispatch.")
    p_rcpt_show.add_argument("dispatch_id", help="Dispatch ID.")

    p_rcpt_list = rcpt_sub.add_parser("list", parents=[common], help="List completion receipts.")
    p_rcpt_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_rcpt_list.add_argument("--task", dest="task_id", default=None, help="Filter by task ID.")

    # ---- request ----
    p_req = sub.add_parser("request", parents=[common], help="Inspect stored idempotent mutation receipts.")
    req_sub = p_req.add_subparsers(dest="action", required=True)

    p_req_show = req_sub.add_parser("show", parents=[common], help="Show a stored mutation receipt by request ID.")
    p_req_show.add_argument("request_id", help="Mutation request ID.")

    p_req_list = req_sub.add_parser("list", parents=[common], help="List recent mutation receipts.")
    p_req_list.add_argument("--limit", type=int, default=50, help="Maximum receipts to list (default: 50).")

    # ---- db ----
    p_db = sub.add_parser(
        "db",
        parents=[common],
        help="Inspect and recover mao SQLite database schema upgrades.",
    )
    db_sub = p_db.add_subparsers(dest="action", required=True)

    p_db_recover = db_sub.add_parser(
        "recover-upgrade",
        parents=[common],
        help=(
            "Inspect legacy schema upgrade conflicts (duplicate active worker rows), "
            "verify process liveness, retire dead/superseded rows, and complete upgrade."
        ),
    )
    p_db_recover.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Inspect conflicting rows and planned actions without modifying the database.",
    )
    p_db_recover.add_argument(
        "--force",
        action="store_true",
        default=False,
        help=(
            "Allow retiring superseded/older unverifiable remote worker rows after verifying "
            "remote exit (live local processes are never retired)."
        ),
    )

    return parser


def _handle_db_command(args: argparse.Namespace, state_dir: Path, *, as_json: bool) -> int:
    action = getattr(args, "action", None)
    if action == "recover-upgrade":
        res = MaoStore.recover_upgrade(
            state_dir,
            dry_run=bool(args.dry_run),
            force=bool(args.force),
        )
        if res.get("dry_run"):
            conflicts = res.get("conflicts") or []
            lines = [
                f"Database: {res['db_path']} (schema v{res['schema_version']} -> v{res['target_schema_version']})",
                f"Conflicting tasks: {res['conflict_task_count']} ({res['conflict_worker_count']} active worker row(s))",
                f"Recoverable: {'yes' if res['recoverable'] else 'no'}",
            ]
            if not res.get("schema_complete", True):
                gap_parts: list[str] = []
                if res.get("missing_tables"):
                    gap_parts.append(f"tables={','.join(res['missing_tables'])}")
                if res.get("missing_columns"):
                    col_desc = ", ".join(
                        f"{t}({','.join(cols)})"
                        for t, cols in sorted(res["missing_columns"].items())
                    )
                    gap_parts.append(f"columns={col_desc}")
                if res.get("missing_constraints"):
                    con_desc = ", ".join(
                        f"{t}({','.join(toks)})"
                        for t, toks in sorted(res["missing_constraints"].items())
                    )
                    gap_parts.append(f"constraints={con_desc}")
                if res.get("missing_indexes"):
                    gap_parts.append(f"indexes={','.join(res['missing_indexes'])}")
                if res.get("invalid_indexes"):
                    inv_desc = ", ".join(
                        f"{idx}({','.join(reasons)})"
                        for idx, reasons in sorted(res["invalid_indexes"].items())
                    )
                    gap_parts.append(f"invalid_indexes={inv_desc}")
                if gap_parts:
                    lines.append(f"Schema gaps: {'; '.join(gap_parts)}")
            if conflicts:
                rows: list[list[Any]] = []
                for c in conflicts:
                    for w in c["workers"]:
                        rows.append(
                            [
                                c["task_id"],
                                w["worker_id"],
                                w["status"],
                                w["host"],
                                w["pid"] if w["pid"] is not None else "-",
                                w["liveness"],
                                w["planned_action"],
                            ]
                        )
                lines.append(
                    _format_table(
                        ["TASK_ID", "WORKER_ID", "STATUS", "HOST", "PID", "LIVENESS", "ACTION"],
                        rows,
                    )
                )
            if res.get("blocking_reasons"):
                for reason in res["blocking_reasons"]:
                    lines.append(f"Blocked: {reason}")
            _print_output(res, as_json=as_json, human_text="\n".join(lines))
            return 0

        if res.get("already_current"):
            human = (
                f"Database {res['db_path']} is already at schema v{res['schema_version']} "
                "with no upgrade conflicts."
            )
        else:
            retired = res.get("retired_workers") or []
            kept = res.get("kept_workers") or []
            lines = [
                f"Upgraded database {res['db_path']} (v{res['previous_schema_version']} -> v{res['schema_version']}).",
                f"Resolved conflicts: {res['conflicts_resolved']} task(s) | Retired: {len(retired)} | Kept: {len(kept)}",
            ]
            for w in retired:
                lines.append(
                    f"  retired {w['worker_id']} (task={w['task_id']}, dispatch={w['dispatch_id']}, "
                    f"liveness={w['liveness']}, reason={w['action_reason']})"
                )
            for w in kept:
                lines.append(
                    f"  kept    {w['worker_id']} (task={w['task_id']}, dispatch={w['dispatch_id']}, "
                    f"liveness={w['liveness']})"
                )
            human = "\n".join(lines)
        _print_output(res, as_json=as_json, human_text=human)
        return 0
    raise ValidationError(f"Unsupported db action: {action!r}")


def _handle_preflight(args: argparse.Namespace, state_dir: Path, *, as_json: bool) -> int:
    result = preflight(state_dir, ttl=args.ttl, refresh=args.refresh)
    rows = []
    for name, agent in result["agents"].items():
        config = {True: "present", False: "absent", None: "unknown"}[agent["login_probe"]["present"]]
        support = {True: "yes", False: "no", None: "unknown"}[agent["headless_supported"]]
        rows.append([
            name, agent["path"] or "(not found)", agent["version"] or "unknown",
            agent["login_state"], config, support, agent["headless_mode"],
        ])
    table = _format_table(["AGENT", "BINARY", "VERSION", "LOGIN", "CONFIG", "HEADLESS", "MODE"], rows)
    summary = f"cached_at={result['cached_at']} from_cache={result['from_cache']} ttl={args.ttl}s"
    _print_output(result, as_json=as_json, human_text=f"{summary}\n{table}")
    return 0


def _routing_file(path: str) -> dict:
    def unique(pairs: list) -> dict:
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValidationError("Duplicate JSON key")
        return result

    try:
        fd = open_regular_nofollow(Path(path), os.O_RDONLY | os.O_NONBLOCK)
        content = read_bounded_utf8_fd(fd, path=path, max_bytes=1024 * 1024)
        data = json.loads(content, object_pairs_hook=unique)
        if not isinstance(data, dict):
            raise ValidationError("Expected a routing JSON object")
        json.dumps(data, allow_nan=False)
        return data
    except (OSError, ValueError, RecursionError) as exc:
        raise ValidationError("Expected a regular UTF-8 routing JSON file") from exc


def _registry_command(args: argparse.Namespace, state_dir: Path) -> dict:
    item = _routing_file(args.file) if hasattr(args, "file") else None
    if args.action == "validate":
        index = validate_site(item)
        return {"valid": True, "counts": {k: len(v) for k, v in index.items()}}
    store = MaoStore(state_dir)
    if args.action == "import":
        return registry.import_site(store, item)
    if args.action == "export":
        return registry.export_site(store)
    if args.action == "snapshot":
        reports = {}
        for pair in args.preflight:
            host, _, path = pair.partition("=")
            if not path or host in reports:
                raise ValidationError("Provide --preflight HOST=FILE once per host")
            reports[identifier(host, "host")] = _routing_file(path)
        inputs = _routing_file(args.inputs) if args.inputs else {}
        if getattr(args, "evidence", None):
            if "evidence" in inputs:
                raise ValidationError("Provide evidence in either --inputs or --evidence, not both")
            ev_file = _routing_file(args.evidence)
            if "measurements" in ev_file:
                raise ValidationError(
                    "Pass a combined measurements+evidence file via --inputs instead of --evidence"
                )
            ev_payload = ev_file["evidence"] if set(ev_file.keys()) == {"evidence"} else ev_file
            inputs = dict(inputs, evidence=ev_payload)
        return registry.snapshot(store, args.wave_id, reports, inputs)
    return registry.entity(store, args.action, args.kind, key=getattr(args, "key", None), item=item)


def _handle_contract(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    if args.action == "list":
        rows = list_contracts(store, args.task_id, args.dispatch_id)
        table = _format_table(
            ["CONTRACT", "TASK", "DISPATCH", "RISK", "SUPERSEDED BY"],
            [[r["contract_id"], r["task_id"], r["dispatch_id"] or "-", r["risk"],
              r["superseded_by"] or "-"] for r in rows],
        )
        _print_output({"contracts": rows}, as_json=as_json, human_text=table)
        return 0
    if args.action == "create":
        try:
            fd = open_regular_nofollow(Path(args.spec_file), os.O_RDONLY | os.O_NONBLOCK)
            spec = json.loads(read_bounded_utf8_fd(fd, path=args.spec_file, max_bytes=1024 * 1024))
        except (OSError, ValueError, RecursionError) as exc:
            raise ValidationError("Expected a regular UTF-8 JSON file for --spec-file") from exc
        data = create_contract(
            store, args.root, spec, task_id=args.task_id, dispatch_id=args.dispatch_id,
            contract_id=args.contract_id, supersedes=args.supersedes,
        )
        summary = f"Sealed {data['contract_id']} ({data['contract_hash']})"
    elif args.action == "show":
        data = show_contract(store, args.contract_id)
        summary = None
    else:
        if args.action == "verify":
            data = verify_contract(store, args.contract_id, args.dispatch_id)
        else:
            data = recheck_contract(store, args.contract_id)
        summary = f"{args.contract_id} {data['verdict']} {' '.join(data['reasons'])}".rstrip()
    _print_output(data, as_json=as_json, human_text=summary)
    return 0


def _parse_actual_roles(items: list[str]) -> dict[str, dict[str, str]]:
    roles: dict[str, dict[str, str]] = {}
    for entry in items:
        role, sep, rhs = entry.partition("=")
        if not sep or not role or not rhs:
            raise ValidationError(f"Expected ROLE=UNIT[:EFFORT], got {entry!r}")
        if role in roles:
            raise ValidationError(f"Duplicate --actual-role for {role!r}")
        parts = rhs.split(":")
        if len(parts) > 2 or not parts[0] or (len(parts) == 2 and not parts[1]):
            raise ValidationError(f"Expected ROLE=UNIT[:EFFORT], got {entry!r}")
        roles[role] = {"unit_id": parts[0], "effort": parts[1] if len(parts) == 2 else "default"}
    return roles


def _handle_evidence(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "record":
        data = record_evidence(
            store,
            dispatch_id=args.dispatch_id,
            unit_id=args.unit_id,
            task_family=args.task_family,
            role=args.role,
            dimension=args.dimension,
            effort=args.effort,
            mode=args.mode,
            deadline_seconds=args.deadline_seconds,
            acceptance_version=args.acceptance_version,
            difficulty=args.difficulty,
            cli_version=args.cli_version,
            notes=args.notes,
        )
        verb = "Replayed" if data["replayed"] else "Recorded"
        summary = (
            f"{verb} evidence attribution {data['attribution_id']} "
            f"(dispatch={data['dispatch_id']}, unit={data['unit_id']}, "
            f"dim={data['dimension']}, family={data['task_family']}, role={data['role']})"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "list":
        rows = list_evidence(
            store,
            unit_id=args.unit_id,
            dispatch_id=args.dispatch_id,
            task_family=args.task_family,
            role=args.role,
            dimension=args.dimension,
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "DISPATCH", "UNIT", "EFFORT", "FAMILY", "ROLE", "DIMENSION", "VERDICT"],
            [
                [
                    str(r["attribution_id"]),
                    r["dispatch_id"],
                    r["unit_id"],
                    r["effort"],
                    r["task_family"],
                    r["role"],
                    r["dimension"],
                    r["verdict"] or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"attributions": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "stats":
        data = compute_stats(
            store,
            unit_id=args.unit_id,
            task_family=args.task_family,
            role=args.role,
            dimension=args.dimension,
            effort=args.effort,
            mode=args.mode,
            acceptance_version=args.acceptance_version,
            difficulty=args.difficulty,
            cli_version=args.cli_version,
            wave_id=args.wave_id,
            window_days=args.window_days,
            as_of=args.as_of,
        )
        q_table = _format_table(
            ["UNIT", "EFFORT", "FAMILY", "ROLE", "DIMENSION", "S/N", "L", "ORD", "HIGH"],
            [
                [
                    q["unit_id"],
                    q["effort"],
                    q["task_family"],
                    q["role"],
                    q["dimension"],
                    f"{q['s']}/{q['n']}",
                    f"{q['L']:.3f}",
                    "pass" if q["gates"]["ordinary"]["passed"] else "fail",
                    "pass" if q["gates"]["high"]["passed"] else "fail",
                ]
                for q in data["quality"]
            ],
        )
        header = f"Window: {data['window']['since']} .. {data['window']['as_of']} ({data['window']['window_days']}d)"
        _print_output(data, as_json=as_json, human_text=f"{header}\n{q_table}")
        return 0
    if action == "export":
        measurements = _routing_file(args.measurements) if args.measurements else None
        data = export_evidence(
            store,
            task_family=args.task_family,
            role=args.role,
            unit_id=args.unit_id,
            mode=args.mode,
            deadline_seconds=args.deadline_seconds,
            acceptance_version=args.acceptance_version,
            difficulty=args.difficulty,
            cli_version=args.cli_version,
            window_days=args.window_days,
            as_of=args.as_of,
            measurements=measurements,
        )
        _print_output(data, as_json=as_json)
        return 0
    raise ValidationError(f"Unsupported evidence action: {action!r}")


def _handle_shadow(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "record":
        plan_data = _routing_file(args.plan_file)
        has_inline = bool(args.actual_path or args.actual_role or args.actual_frozen)
        if args.actual_file and has_inline:
            raise ValidationError("Provide either --actual-file or inline --actual-* flags, not both")
        if not args.actual_file and not has_inline:
            raise ValidationError("Provide actual assignment via --actual-file, --actual-frozen, or --actual-path/--actual-role")
        if args.actual_file:
            act_path, act_roles, act_frozen = parse_actual_file(_routing_file(args.actual_file))
        else:
            act_frozen = bool(args.actual_frozen)
            act_path = args.actual_path
            act_roles = _parse_actual_roles(args.actual_role) if args.actual_role else None
        data = record_comparison(
            store,
            plan_data=plan_data,
            actual_path=act_path,
            actual_roles=act_roles,
            actual_frozen=act_frozen,
            task_id=args.task_id,
            dispatch_id=args.dispatch_id,
            task_family=args.task_family,
            risk=args.risk,
            override_reason=args.override_reason,
            outcome=args.outcome,
            outcome_notes=args.outcome_notes,
            comparison_id=args.comparison_id,
        )
        match_str = "HIT" if data["exact_match"] else f"DISAGREE ({','.join(data['disagreement_reasons'])})"
        summary = f"Recorded shadow comparison {data['comparison_id']}: {match_str}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "outcome":
        data = record_outcome(store, args.comparison_id, outcome=args.outcome, notes=args.notes)
        verb = "Replayed" if data["replayed"] else "Recorded"
        summary = f"{verb} outcome {data['outcome']} on {data['comparison_id']}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "show":
        data = show_comparison(store, args.comparison_id)
        _print_output(data, as_json=as_json)
        return 0
    if action == "list":
        rows = list_comparisons(
            store,
            task_family=args.task_family,
            strategy_version=args.strategy_version,
            plan_status=args.plan_status,
            outcome=args.outcome,
            disagreements_only=bool(args.disagreements_only),
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "STATUS", "MATCH", "FAMILY", "OUTCOME", "REASONS"],
            [
                [
                    r["comparison_id"],
                    r["plan_status"],
                    "hit" if r["exact_match"] else "diff",
                    r["task_family"] or "-",
                    r["outcome"] or "pending",
                    ",".join(r["disagreement_reasons"]) or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"comparisons": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "report":
        data = comparison_report(
            store,
            task_family=args.task_family,
            strategy_version=args.strategy_version,
            plan_status=args.plan_status,
            outcome=args.outcome,
            window_days=args.window_days,
            as_of=args.as_of,
        )
        rate = f"{data['hit_rate']:.1%}" if data["hit_rate"] is not None else "n/a"
        header = (
            f"Shadow report: total={data['total']} hits={data['hits']} "
            f"disagreements={data['disagreements_count']} hit_rate={rate}"
        )
        table = _format_table(
            ["ID", "PLAN_STATUS", "FAMILY", "OUTCOME", "DISAGREEMENT"],
            [
                [
                    d["comparison_id"],
                    d["plan_status"],
                    d["task_family"] or "-",
                    d["outcome"] or "pending",
                    ",".join(d["disagreement_reasons"]),
                ]
                for d in data["disagreements"]
            ],
        )
        _print_output(data, as_json=as_json, human_text=f"{header}\n{table}")
        return 0
    raise ValidationError(f"Unsupported shadow action: {action!r}")


def _handle_probe_suite(args: argparse.Namespace, *, as_json: bool) -> int:
    suite = load_suite(
        suite_version=args.suite_version,
        suite_file=args.suite_file,
        expected_sha256=args.expected_sha256,
    )
    out = dict(suite)
    out["cases"] = [
        _strip_hidden_acceptance(c, include_acceptance=bool(args.include_acceptance))
        for c in suite["cases"]
    ]
    table = _format_table(
        ["CASE_ID", "DIMENSION", "TASK_FAMILY", "ROLE", "DIFFICULTY"],
        [[c["case_id"], c["dimension"], c["task_family"], c["role"], c["difficulty"]] for c in out["cases"]],
    )
    header = f"Probe suite {out['suite_version']} sha256={out['suite_sha256']} ({len(out['cases'])} cases)"
    _print_output(out, as_json=as_json, human_text=f"{header}\n{table}")
    return 0


def _handle_probe(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "plan":
        data = plan_probe(
            store,
            unit_id=args.unit_id,
            effort=args.effort,
            dimension=args.dimension,
            suite_version=args.suite_version,
            suite_file=args.suite_file,
            expected_sha256=args.expected_sha256,
            min_interval_days=args.min_interval_days,
            max_cases=args.max_cases,
            case_ids=args.case_ids,
            as_of=args.as_of,
            approver=args.approver,
            approval_reason=args.approval_reason,
            approval_expiry=args.approval_expiry,
            reserve=bool(args.reserve),
            plan_id=args.plan_id,
            wave_id=args.wave_id,
            probe_run_id=args.probe_run_id,
            include_acceptance=bool(args.include_acceptance),
        )
        summary = (
            f"Probe plan unit={data['unit_id']} ({data['effort']}) eligible={data['eligible']} "
            f"due={data['due']} cases={len(data['cases'])} reserved={data['reserved']}"
        )
        if data["reasons"]:
            summary += f" reasons={','.join(data['reasons'])}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "record":
        data = record_probe_result(
            store,
            dispatch_id=args.dispatch_id,
            unit_id=args.unit_id,
            case_id=args.case_id,
            probe_run_id=args.probe_run_id,
            effort=args.effort,
            suite_version=args.suite_version,
            suite_file=args.suite_file,
            expected_sha256=args.expected_sha256,
            approver=args.approver,
            approval_reason=args.approval_reason,
            approval_expiry=args.approval_expiry,
            notes=args.notes,
            min_drift_n=args.min_drift_n,
            pass_rate_drop_threshold=args.pass_rate_drop,
            beta_l_drop_threshold=args.beta_l_drop,
        )
        pr = data["probe_result"]
        verb = "Replayed" if data["replayed"] else "Recorded"
        summary = (
            f"{verb} probe result {pr['probe_result_id']} (run={pr['probe_run_id']}, "
            f"case={pr['case_id']}, verdict={pr['verdict']}, dup={pr['is_duplicate_case']})"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "status":
        rows = get_probe_status(
            store,
            unit_id=args.unit_id,
            effort=args.effort,
            dimension=args.dimension,
            suite_version=args.suite_version,
            stale_only=bool(args.stale_only),
        )
        table = _format_table(
            ["UNIT", "EFFORT", "DIMENSION", "SUITE", "BASE", "LATEST", "STALE", "REASON"],
            [
                [
                    r["unit_id"],
                    r["effort"],
                    r["dimension"],
                    r["suite_version"],
                    f"{r['baseline']['s']}/{r['baseline']['n']}",
                    f"{r['latest']['s']}/{r['latest']['n']}",
                    "YES" if r["stale"] else "no",
                    r["stale_reason"] or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"baselines": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "list":
        rows = list_probe_results(
            store,
            unit_id=args.unit_id,
            probe_run_id=args.probe_run_id,
            suite_version=args.suite_version,
            dimension=args.dimension,
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "RUN", "DISPATCH", "UNIT", "CASE", "VERDICT", "DUP", "EXCLUDED"],
            [
                [
                    str(r["probe_result_id"]),
                    r["probe_run_id"],
                    r["dispatch_id"],
                    r["unit_id"],
                    r["case_id"],
                    r["verdict"],
                    "yes" if r["is_duplicate_case"] else "no",
                    r["exclusion_reason"] or "-",
                ]
                for r in rows
            ],
        )
        _print_output({"results": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "reset-baseline":
        data = reset_probe_baseline(
            store,
            unit_id=args.unit_id,
            dimension=args.dimension,
            reason=args.reason,
            effort=args.effort,
            suite_version=args.suite_version,
            actor=args.actor,
            from_run_id=args.from_run_id,
            clear_baseline=bool(args.clear_baseline),
        )
        summary = (
            f"Reset probe baseline for {args.unit_id} ({args.effort}) {args.dimension} "
            f"[cleared={data['cleared']}]"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "events":
        rows = list_drift_events(
            store,
            unit_id=args.unit_id,
            dimension=args.dimension,
            suite_version=args.suite_version,
            limit=args.limit,
        )
        table = _format_table(
            ["ID", "TYPE", "UNIT", "DIMENSION", "RUN", "ACTOR", "REASON"],
            [
                [
                    str(r["event_id"]),
                    r["event_type"],
                    r["unit_id"],
                    r["dimension"],
                    r["probe_run_id"] or "-",
                    r["actor"],
                    r["reason"][:50],
                ]
                for r in rows
            ],
        )
        _print_output({"events": rows}, as_json=as_json, human_text=table)
        return 0
    raise ValidationError(f"Unsupported probe action: {action!r}")


def _handle_worktree(args: argparse.Namespace, store: MaoStore, as_json: bool) -> int:
    action = args.action
    if action == "create":
        data = create_worktree(
            store,
            repo_path=args.repo_path,
            dest_path=args.dest_path,
            branch=args.branch,
            base_ref=args.base_ref,
            existing_branch=bool(args.existing_branch),
            worktree_id=args.worktree_id,
            host=args.host,
        )
        summary = f"Created worktree {data['worktree_id']} at {data['worktree_path']} (branch={data['branch']})"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "list":
        rows = list_worktrees(store, status=args.status, repo_path=args.repo_path)
        table = _format_table(
            ["WORKTREE_ID", "STATUS", "BRANCH", "RETAINED", "CLAIM", "PATH"],
            [
                [
                    r["worktree_id"],
                    r["status"],
                    r["branch"],
                    "yes" if r["retained"] else "no",
                    (
                        f"active:{r['active_claim']['claim_id']}"
                        if r["active_claim"]
                        else (f"stale:{r['stale_claim']['claim_id']}" if r["stale_claim"] else "-")
                    ),
                    r["worktree_path"],
                ]
                for r in rows
            ],
        )
        _print_output({"worktrees": rows}, as_json=as_json, human_text=table)
        return 0
    if action == "show":
        data = get_worktree(store, args.worktree_id)
        _print_output(data, as_json=as_json)
        return 0
    if action == "claim":
        data = claim_worktree(
            store,
            args.worktree_id,
            task_id=args.task_id,
            dispatch_id=args.dispatch_id,
            principal_id=args.principal_id,
        )
        verb = "Replayed" if data["replayed"] else "Claimed"
        summary = f"{verb} worktree {data['worktree_id']} (claim_id={data['claim_id']})"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "release":
        data = release_worktree(
            store,
            args.worktree_id,
            task_id=args.task_id,
            dispatch_id=args.dispatch_id,
            principal_id=args.principal_id,
            release_stale=bool(args.release_stale),
            reason=args.reason,
        )
        verb = "Replayed release on" if data["replayed"] else "Released"
        summary = f"{verb} worktree {data['worktree_id']} (claim_id={data['claim_id']})"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "mark-stale":
        data = mark_worktree_stale(store, args.worktree_id, reason=args.reason)
        summary = f"Marked worktree {data['worktree_id']} stale"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "retain":
        data = retain_worktree(
            store, args.worktree_id, reason=args.reason, clear=bool(args.clear)
        )
        verb = "Cleared retention on" if args.clear else "Retained"
        summary = f"{verb} worktree {data['worktree_id']}"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "remove":
        data = remove_worktree(store, args.worktree_id, confirm=bool(args.confirm))
        branch_note = (
            f"branch {data['branch']} retained"
            if data.get("branch_retained")
            else f"registered branch {data['branch']} not present"
        )
        summary = f"Removed worktree {data['worktree_id']} ({branch_note})"
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    if action == "reconcile":
        data = reconcile_worktree(store, args.worktree_id)
        summary = (
            f"Reconciled worktree {data['worktree_id']}: status={data['status']} "
            f"action={data['reconcile_action']}"
        )
        _print_output(data, as_json=as_json, human_text=summary)
        return 0
    raise ValidationError(f"Unsupported worktree action: {action!r}")


def _read_outcome_json(args: argparse.Namespace, *, required: bool = True) -> Any:
    if args.file is None and args.value is None and not required:
        return {}
    raw = _read_text_or_file(args.value, args.file, text_flag="--value", file_flag="--file")
    return outcome.parse_json(raw)


def _outcome_command(args: argparse.Namespace, store: MaoStore) -> Any:
    action = args.action
    if args.group == "task":
        if args.spec_action == "set":
            return store.set_task_spec(args.task_id, _read_outcome_json(args), version=args.version)
        return store.get_task_spec(args.task_id, args.version)
    if args.group == "workspace":
        if action == "register":
            identity = outcome.parse_json(args.identity) if args.identity is not None else None
            return store.register_workspace(
                args.workspace_id, args.kind, args.root, host=args.host, identity=identity,
                provider=args.provider, provider_version=args.provider_version,
                rebind=args.rebind, generation=args.generation,
            )
        if action == "show":
            return store.get_workspace(args.workspace_id)
        if action == "claim":
            return store.claim_workspace(args.workspace_id, args.dispatch_id, args.generation)
        if action == "reconcile":
            return store.reconcile_workspace(args.workspace_id)
        return store.release_workspace(args.workspace_id, args.dispatch_id, args.generation)
    if args.group == "outcome":
        target = getattr(args, "dispatch_id", None)
        link = store.get_ssh_dispatch_link(target) if target else None
        if link is not None:
            if action in ("show", "ingest"):
                return ssh_dispatch.ssh_dispatch_operation(store, link, action)
            if action == "observe":
                if any(getattr(args, key) is not None for key in
                       ("file", "value", "item", "collector", "collector_version", "error", "digest")):
                    raise ValidationError("Managed SSH observes its report with the execution host's collector")
                return ssh_dispatch.ssh_dispatch_operation(store, link, "observe", request_id=args.request_id)
            if action == "review":
                return ssh_dispatch.ssh_dispatch_operation(
                    store, link, "review", check_id=args.check, subject_digest=args.subject_digest,
                    reviewer=args.reviewer, verdict=args.verdict, notes=args.notes, request_id=args.request_id,
                )
            raise ValidationError("Managed SSH outcome declarations are ingested on the execution host")
        if action == "declare":
            token = args.launch_token
            if token is None and os.environ.get("MAO_DISPATCH_ID") == args.dispatch_id:
                token = os.environ.get("MAO_LAUNCH_TOKEN")
            return store.declare_outcome(args.dispatch_id, args.completion, _read_outcome_json(args), launch_token=token)
        if action == "show":
            return store.get_outcome(args.dispatch_id)
        if action == "ingest":
            return store.ingest_outcome(args.dispatch_id)
        if action == "providers":
            return outcome_providers.describe()
        if action in ("merge-check", "integrate"):
            return store.merge_check_outcomes(args.dispatch_ids, target=args.target, integrate=action == "integrate")
        if action == "observe":
            params = {"dispatch_id": args.dispatch_id, "item_id": args.item, "collector": args.collector}
            if args.file is None and args.value is None:
                if any(value is not None for value in (args.collector_version, args.error, args.digest)):
                    raise ValidationError("Manual observation options require --file or --value")
                mutate = store.collect_outcome
            else:
                if not args.item or not args.collector or not args.collector_version:
                    raise ValidationError("Manual observation requires --item, --collector and --collector-version")
                mutate = store.observe_outcome
                params.update(
                    collector_version=args.collector_version, payload=_read_outcome_json(args),
                    error=args.error, digest=args.digest,
                )
        else:
            mutate = store.review_outcome
            params = {
                "dispatch_id": args.dispatch_id, "check_id": args.check, "subject_digest": args.subject_digest,
                "reviewer": args.reviewer, "verdict": args.verdict, "notes": args.notes,
            }
    else:
        if action in ("intent", "compensate"):
            token = None
            if action == "intent" and os.environ.get("MAO_DISPATCH_ID") == args.dispatch_id:
                token = os.environ.get("MAO_LAUNCH_TOKEN")
            return store.record_effect_intent(
                args.dispatch_id, args.effect, args.idempotency_key, expires_at=args.expires_at,
                max_calls=args.max_calls, args_digest=args.args_digest, compensates=getattr(args, "compensates", None),
                launch_token=token,
            )
        if action == "list":
            return {"effects": store.list_effects(args.dispatch_id)}
        if action == "event":
            token = os.environ.get("MAO_LAUNCH_TOKEN") if os.environ.get("MAO_DISPATCH_ID") == args.dispatch_id else None
            return store.report_unmediated_effect(args.dispatch_id, args.effect, launch_token=token)
        service = EffectService(store)
        if action == "execute":
            return service.execute(args.dispatch_id, args.effect, args.idempotency_key, args_digest=args.args_digest)
        return service.readback(
            args.dispatch_id, args.effect, args.idempotency_key, audit_id=args.audit_id, reconcile=action == "reconcile",
        )
    result, replayed = store.execute_idempotent(
        args.request_id, f"{args.group}.{action}", params, lambda: mutate(**params),
    )
    return dict(result, replayed=True) if replayed else result


def _handle_command(args: argparse.Namespace, store: MaoStore, wm: WorkerManager, as_json: bool) -> int:
    group = args.group
    action = getattr(args, "action", None)

    if group in ("workspace", "outcome", "effect") or (group == "task" and action == "spec"):
        _print_output(_outcome_command(args, store), as_json=as_json)
        return 0

    if group == "probe":
        return _handle_probe(args, store, as_json)

    if group == "worktree":
        return _handle_worktree(args, store, as_json)

    if group == "evidence":
        return _handle_evidence(args, store, as_json)

    if group == "shadow":
        return _handle_shadow(args, store, as_json)

    if group == "contract":
        return _handle_contract(args, store, as_json)

    if group == "ledger":
        if action == "record":
            entry = store.record_failure(args.failure_class, args.reason, dispatch_id=args.dispatch_id)
            _print_output(
                entry, as_json=as_json,
                human_text=f"Recorded {entry['failure_class']} as entry {entry['entry_id']}",
            )
        else:
            entries = store.list_failures(
                failure_class=args.failure_class, dispatch_id=args.dispatch_id, limit=args.limit,
            )
            table = _format_table(
                ["ID", "CLASS", "DISPATCH", "SOURCE", "CREATED_AT", "REASON"],
                [[str(e["entry_id"]), e["failure_class"], e["dispatch_id"] or "-",
                  e["source"], e["created_at"], e["reason"]] for e in entries],
            )
            _print_output({"entries": entries}, as_json=as_json, human_text=table)
        return 0

    if group == "pool":
        if action in ("reserve", "release"):
            if action == "reserve":
                reservation = store.reserve_pool(
                    args.pool_id, args.plan_id, units=args.units, wave_id=args.wave_id,
                    adjudication=args.adjudication,
                )
            else:
                reservation = store.release_pool(args.pool_id, args.plan_id)
            state = "released" if reservation["released_at"] else "reserved"
            summary = (
                f"{reservation['pool_id']} / {reservation['plan_id']}: {state} "
                f"{reservation['units']} unit(s) in wave {reservation['wave_id']}"
            )
            if reservation["replayed"]:
                summary += " (replayed)"
            _print_output(reservation, as_json=as_json, human_text=summary)
            return 0
        if action == "list":
            pools = store.list_pools()
        elif action == "create":
            pools = [store.create_pool(
                args.pool_id, args.max_lanes, per_wave_cap=args.per_wave_cap,
                scarcity=args.scarcity, reserve_floor=args.reserve_floor,
            )]
        elif action == "cooldown":
            pools = [store.cooldown_pool(args.pool_id, args.seconds)]
        else:
            pools = [store.get_pool(args.pool_id)]
        table = _format_table(
            ["POOL", "ACTIVE", "MAX_LANES", "WAVE_CAP", "COOLDOWN_UNTIL"],
            [[p["pool_id"], str(p["active_units"]), str(p["max_lanes"]),
              str(p["per_wave_cap"] or "-"), p["cooldown_until"] or "-"] for p in pools],
        )
        _print_output({"pools": pools} if action == "list" else pools[0], as_json=as_json, human_text=table)
        return 0

    if group == "run":
        if action == "create":
            payload = {"name": args.name, "objective": args.objective, "run_id": args.run_id}
            run, replayed = store.execute_idempotent(
                args.request_id,
                "run.create",
                payload,
                lambda: store.create_run(
                    name=args.name, objective=args.objective, run_id=args.run_id
                ),
            )
            out_run = dict(run, replayed=True) if replayed else run
            _print_output(
                out_run,
                as_json=as_json,
                human_text=f"{'Replayed' if replayed else 'Created'} run {run['run_id']} ({run['name']})",
            )
            return 0
        if action == "list":
            runs = store.list_runs(status=args.status)
            table = _format_table(
                ["RUN_ID", "STATUS", "NAME", "CREATED_AT"],
                [[r["run_id"], r["status"], r["name"], r["created_at"]] for r in runs],
            )
            _print_output({"runs": runs}, as_json=as_json, human_text=table)
            return 0
        if action == "show":
            wm.refresh_active_workers(run_id=args.run_id)
            info = store.show_run(args.run_id)
            summary = (
                f"Run {info['run_id']} [{info['status']}] ({info['convergence']}) — {info['name']}\n"
                f"Objective: {info['objective'] or '(none)'}\n"
                f"Tasks: {info['task_counts']} | Active workers: {info['active_workers']} | "
                f"Open gates: {info['open_gates']} | Unacked msgs: {info['unacked_messages']}"
            )
            _print_output(info, as_json=as_json, human_text=summary)
            return 0
        if action == "stop":
            # Stop the run first to immediately fence out concurrent task/dispatch starts.
            run = store.stop_run(args.run_id)
            stopped_workers: list[dict[str, Any]] = []
            if args.stop_workers:
                for w in store.list_workers(run_id=args.run_id):
                    if w["status"] in ("starting", "running", "stalled"):
                        stopped_workers.append(wm.stop_worker(w["worker_id"], reason="Run stopped"))
            payload = {"run": run, "stopped_workers": stopped_workers}
            _print_output(
                payload,
                as_json=as_json,
                human_text=f"Stopped run {run['run_id']} (stopped {len(stopped_workers)} worker(s))",
            )
            return 0
        if action == "complete":
            wm.refresh_active_workers(run_id=args.run_id)
            run = store.complete_run(args.run_id, force=args.force)
            _print_output(run, as_json=as_json, human_text=f"Completed run {run['run_id']}")
            return 0
        if action == "resume":
            run = store.resume_run(args.run_id)
            _print_output(run, as_json=as_json, human_text=f"Resumed run {run['run_id']} [{run['status']}]")
            return 0

    if group == "task":
        if action == "create":
            deps = _parse_csv_list(args.depends_on)
            norm_brief = (
                normalize_task_path(args.brief, "brief_path", remote=args.remote)
                if args.brief and args.brief.strip()
                else args.brief
            )
            norm_task_dir = (
                normalize_task_path(args.task_dir, "task_dir", remote=args.remote)
                if args.task_dir is not None and args.task_dir.strip()
                else args.task_dir
            )
            norm_result_file = (
                normalize_task_path(args.result_file, "result_file", remote=args.remote)
                if args.result_file is not None and args.result_file.strip()
                else args.result_file
            )
            payload = {
                "run_id": args.run_id,
                "slug": args.slug,
                "brief_path": norm_brief,
                "title": args.title,
                "task_dir": norm_task_dir,
                "result_file": norm_result_file,
                "depends_on": deps,
                "task_id": args.task_id,
            }
            task, replayed = store.execute_idempotent(
                args.request_id,
                "task.create",
                payload,
                lambda: store.create_task(
                    run_id=args.run_id,
                    slug=args.slug,
                    brief_path=norm_brief,
                    title=args.title,
                    task_dir=norm_task_dir,
                    result_file=norm_result_file,
                    depends_on=deps,
                    task_id=args.task_id,
                    remote=args.remote,
                ),
            )
            out_task = dict(task, replayed=True) if replayed else task
            _print_output(
                out_task,
                as_json=as_json,
                human_text=(
                    f"{'Replayed' if replayed else 'Created'} task {task['task_id']} "
                    f"[{task['status']}] (deps={task['depends_on']})"
                ),
            )
            return 0
        if action == "add-dep":
            task = store.add_dependency(args.task_id, args.depends_on)
            _print_output(
                task,
                as_json=as_json,
                human_text=f"Added dependency {args.depends_on} -> {args.task_id} (status={task['status']})",
            )
            return 0
        if action == "list":
            tasks = store.list_tasks(run_id=args.run_id, status=args.status)
            table = _format_table(
                ["TASK_ID", "RUN_ID", "STATUS", "VERIFIED", "DISPATCH", "SLUG"],
                [
                    [
                        t["task_id"],
                        t["run_id"],
                        t["status"],
                        t["verification_status"],
                        t["current_dispatch_id"] or "-",
                        t["slug"],
                    ]
                    for t in tasks
                ],
            )
            _print_output({"tasks": tasks}, as_json=as_json, human_text=table)
            return 0
        if action == "show":
            task = store.get_task(args.task_id)
            note_line = f"\nProgress Note: {task['progress_note']} ({task['progress_updated_at']})" if task.get("progress_note") else ""
            text = (
                f"Task {task['task_id']} [{task['status']}] ({task['verification_status']})\n"
                f"Run: {task['run_id']} | Slug: {task['slug']} | Title: {task['title']}\n"
                f"Brief: {task['brief_path']}\n"
                f"Task Dir: {task['task_dir']} | Result File: {task['result_file'] or '-'}\n"
                f"Depends On: {task['depends_on']} | Dependents: {task['dependents']}\n"
                f"Open Gates: {task['open_gate_ids']} | Current Dispatch: {task['current_dispatch_id'] or '-'}{note_line}"
            )
            _print_output(task, as_json=as_json, human_text=text)
            return 0
        if action == "ready":
            tasks = store.ready_tasks(run_id=args.run_id)
            table = _format_table(
                ["TASK_ID", "RUN_ID", "SLUG", "BRIEF"],
                [[t["task_id"], t["run_id"], t["slug"], t["brief_path"]] for t in tasks],
            )
            _print_output({"tasks": tasks}, as_json=as_json, human_text=table)
            return 0
        if action == "dag":
            run_id = args.run_id or args.run_id_pos
            if not run_id:
                raise ValidationError("Provide a run ID via positional argument or --run <run_id>")
            dag = store.get_dag(run_id)
            edges_str = ", ".join(f"{e['from']}->{e['to']}" for e in dag["edges"]) or "(none)"
            text = (
                f"DAG for run {dag['run_id']}\n"
                f"Topological order: {' -> '.join(dag['topological_order']) or '(empty)'}\n"
                f"Edges: {edges_str}"
            )
            _print_output(dag, as_json=as_json, human_text=text)
            return 0
        if action == "reopen":
            task = store.reopen_task(
                args.task_id,
                notes=args.notes,
                reopened_by=args.reopened_by,
                cascade=args.cascade,
            )
            _print_output(
                task,
                as_json=as_json,
                human_text=f"Reopened task {task['task_id']} [{task['status']}]",
            )
            return 0
        if action == "note":
            resolved_task_id = _resolve_env_arg(args.task_id, "MAO_TASK_ID", "<task_id>")
            assert resolved_task_id is not None
            note_text = _read_text_or_file(
                args.note,
                args.note_file,
                text_flag="--note",
                file_flag="--note-file",
                required=True,
            )
            disp = store.record_progress_note(task_id=resolved_task_id, note=note_text)
            _print_output(
                disp,
                as_json=as_json,
                human_text=f"Recorded progress note on {disp['dispatch_id']}: {disp['progress_note']}",
            )
            return 0

    if group == "dispatch":
        if action == "ssh":
            _print_output(ssh_dispatch.start_ssh_dispatch(
                store, task_id=args.task_id, host=args.host, remote_root=args.remote_root,
                remote_mao=args.remote_mao, request_id=args.request_id, agent=args.agent,
                spec_version=args.spec_version, model=args.model, effort=args.effort, timeout=args.timeout,
            ), as_json=as_json)
            return 0
        if action == "report":
            link = store.get_ssh_dispatch_link(args.dispatch_id)
            if link is None:
                raise ValidationError("Dispatch report requires a managed SSH dispatch")
            report = ssh_dispatch.ssh_dispatch_operation(store, link, "report")
            _print_output(report, as_json=as_json, human_text=report["text"].rstrip("\n"))
            return 0
        if action == "reject":
            link = store.get_ssh_dispatch_link(args.dispatch_id)
            _print_output(
                ssh_dispatch.ssh_dispatch_operation(store, link, "reject", reason=args.reason, actor=args.actor)
                if link else store.reject_dispatch(args.dispatch_id, reason=args.reason, actor=args.actor),
                as_json=as_json,
            )
            return 0
        if action == "quick":
            res = _dispatch_quick(args, store, wm)
            wait_timed_out = bool(args.wait and res.get("wait_timed_out"))
            if args.dry_run:
                spec = res["launch_spec"]
                human_text = f"Dry-run [{spec['adapter']}@{spec['host']} protocol={res['protocol_mode']}]: {' '.join(spec['exec_command'])}"
            else:
                w = res.get("worker") if isinstance(res.get("worker"), dict) else {}
                human_text = (
                    f"{'Replayed' if res.get('replayed') else 'Quick-dispatched'} {res['dispatch_id']} "
                    f"[{w.get('status', 'unknown')}] (protocol={res['protocol_mode']}, result={res['result_file']})"
                )
                if wait_timed_out:
                    human_text += "\nWarning: --wait deadline exceeded before worker exited."
            _print_output(res, as_json=as_json, human_text=human_text)
            return 1 if wait_timed_out else 0
        if action == "accept":
            res = _dispatch_accept(args, store)
            human_text = (
                f"Accepted {res['dispatch_id']} [{res['verification_status']}] "
                f"(run_completed={res['run_completed']})"
            )
            _print_output(res, as_json=as_json, human_text=human_text)
            return 0
        if action == "create":
            payload = {
                "task_id": args.task_id,
                "retry_of": args.retry_of,
                "change_summary": args.changes,
                "dispatch_id": args.dispatch_id,
                "override_prior_worker": False,
            }
            binding = dict(spec_version=args.spec_version, workspace_id=args.workspace_id)
            payload.update(binding)
            disp, replayed = store.execute_idempotent(
                args.request_id,
                "dispatch.create",
                payload,
                lambda: store.create_dispatch(
                    task_id=args.task_id,
                    retry_of=args.retry_of,
                    change_summary=args.changes,
                    dispatch_id=args.dispatch_id,
                    **binding,
                ),
            )
            out_disp = dict(disp, replayed=True) if replayed else disp
            _print_output(
                out_disp,
                as_json=as_json,
                human_text=(
                    f"{'Replayed' if replayed else 'Created'} dispatch {disp['dispatch_id']} "
                    f"(attempt {disp['attempt']}, retry_of={disp['retry_of'] or '-'})"
                ),
            )
            return 0
        if action == "list":
            dispatches = store.list_dispatches(run_id=args.run_id, task_id=args.task_id)
            table = _format_table(
                ["DISPATCH_ID", "TASK_ID", "ATTEMPT", "STATUS", "FAILS", "RETRY_OF"],
                [
                    [
                        d["dispatch_id"],
                        d["task_id"],
                        str(d["attempt"]),
                        d["status"],
                        str(d["failure_count"]),
                        d["retry_of"] or "-",
                    ]
                    for d in dispatches
                ],
            )
            _print_output({"dispatches": dispatches}, as_json=as_json, human_text=table)
            return 0
        if action == "show":
            disp = store.get_dispatch(args.dispatch_id)
            link = store.get_ssh_dispatch_link(args.dispatch_id)
            if link is not None:
                disp["ssh"] = {key: link[key] for key in ("host", "remote_root", "binding")}
            note_line = (
                f"\nProgress Note: {disp['progress_note']} ({disp['progress_updated_at']})"
                if disp.get("progress_note")
                else ""
            )
            fail_line = (
                f"\nFailures: {disp['failure_count']} (last: {disp['last_failure'] or '-'})"
                if disp.get("failure_count") or disp.get("last_failure")
                else ""
            )
            override_line = ""
            if disp.get("prior_worker_override"):
                ov_workers = [
                    str(w.get("worker_id"))
                    for w in ((disp.get("prior_worker_override_details") or {}).get("overridden_workers") or [])
                    if isinstance(w, dict) and w.get("worker_id")
                ]
                override_line = (
                    f"\nPrior Worker Override: YES ({', '.join(ov_workers) or 'recorded'})"
                )
            text = (
                f"Dispatch {disp['dispatch_id']} [{disp['status']}] (attempt {disp['attempt']})\n"
                f"Task: {disp['task_id']} | Run: {disp['run_id']}\n"
                f"Retry Chain: {' -> '.join(disp['retry_chain'])}\n"
                f"Changes: {disp['change_summary'] or '-'}\n"
                f"Task Dir: {disp['task_dir']}\n"
                f"Receipt: {disp['receipt']['outcome'] if disp['receipt'] else 'NONE'}"
                f"{fail_line}{override_line}{note_line}"
            )
            _print_output(disp, as_json=as_json, human_text=text)
            return 0
        if action == "note":
            resolved_dispatch_id = _resolve_env_arg(
                args.dispatch_id, "MAO_DISPATCH_ID", "<dispatch_id>"
            )
            assert resolved_dispatch_id is not None
            note_text = _read_text_or_file(
                args.note,
                args.note_file,
                text_flag="--note",
                file_flag="--note-file",
                required=True,
            )
            disp = store.record_progress_note(dispatch_id=resolved_dispatch_id, note=note_text)
            _print_output(
                disp,
                as_json=as_json,
                human_text=f"Recorded progress note on {disp['dispatch_id']}: {disp['progress_note']}",
            )
            return 0

    if group == "worker":
        if action == "start":
            cmd_tokens: list[str] = []
            if args.cmd:
                cmd_tokens.extend(args.cmd)
            if args.extra_cmd:
                extras = list(args.extra_cmd)
                if extras and extras[0] == "--":
                    extras = extras[1:]
                cmd_tokens.extend(extras)
            allowed = _parse_csv_list(args.allowed_tools) if args.allowed_tools is not None else None
            disallowed = _parse_csv_list(args.disallowed_tools) if args.disallowed_tools is not None else None
            req_payload: dict[str, Any] = {
                "task_id": args.task_id,
                "adapter": args.agent,
                "host": "local",
                "workdir": args.workdir,
                "model": args.model,
                "effort": args.effort,
                "permission_mode": args.permission_mode,
                "allowed_tools": allowed,
                "disallowed_tools": disallowed,
                "allow_interactive_tools": args.allow_interactive_tools,
                "dangerously_skip_permissions": False,
                "timeout_sec": args.timeout_sec,
                "stall_timeout_sec": args.stall_timeout_sec,
                "log_file": args.log_file,
                "result_file": args.result_file,
                "retry_of": args.retry_of,
                "change_summary": args.changes,
                "dispatch_id": args.dispatch_id,
                "binary": args.binary,
                "command_template": cmd_tokens if cmd_tokens else None,
                "env_path": None,
                "prompt_prefix": args.prompt_prefix,
                "protocol_mode": args.protocol_mode,
                "override_prior_worker": False,
            }
            for key in ("sandbox", "spec_version", "workspace_id"):
                if getattr(args, key) is not None:
                    req_payload[key] = getattr(args, key)
            if args.dry_run:
                res = wm.start_worker(**req_payload, wait=args.wait, dry_run=True)
                replayed = False
            elif args.request_id is None:
                res = wm.start_worker(**req_payload, wait=args.wait)
                replayed = False
            else:
                req_state, cached_res = store.begin_mutation_receipt(
                    args.request_id, "worker.start", req_payload,
                )
                if req_state == "completed":
                    assert cached_res is not None
                    res = cached_res
                    replayed = True
                    if args.wait and isinstance(res.get("worker"), dict):
                        wid = res["worker"].get("worker_id")
                        if wid:
                            res = wm.wait_worker(
                                wid,
                                timeout_sec=args.timeout_sec,
                                launch_spec=res.get("launch_spec"),
                            )
                            store.complete_mutation_receipt(args.request_id, res)
                else:
                    replayed = False

                    registered_info: dict[str, Any] = {}

                    def _checkpoint_worker(
                        wrk: dict[str, Any], disp: dict[str, Any], spec_dict: dict[str, Any]
                    ) -> None:
                        registered_info["worker_id"] = wrk["worker_id"]
                        registered_info["dispatch_id"] = disp["dispatch_id"]
                        registered_info["launch_spec"] = spec_dict
                        store.checkpoint_mutation_receipt(
                            args.request_id,
                            {
                                "_worker_id": wrk["worker_id"],
                                "_dispatch_id": disp["dispatch_id"],
                                "_launch_spec": spec_dict,
                            },
                        )

                    try:
                        # Launch without waiting first so the mutation receipt completes
                        # immediately after spawn and survives Ctrl-C/SSH drops during --wait.
                        res = wm.start_worker(**req_payload, on_worker_registered=_checkpoint_worker)
                    except BaseException:
                        wid_reg = registered_info.get("worker_id")
                        if wid_reg:
                            # If supervisor was already spawned and caller was interrupted
                            # during startup handoff, complete the receipt instead of discarding it.
                            wrk_now = store.get_worker(wid_reg)
                            if wrk_now.get("termination_reason") == "spawn_failed":
                                store.discard_mutation_receipt(args.request_id)
                            else:
                                disp_now = store.get_dispatch(registered_info["dispatch_id"])
                                store.complete_mutation_receipt(
                                    args.request_id,
                                    {
                                        "dispatch": disp_now,
                                        "worker": wrk_now,
                                        "launch_spec": registered_info.get("launch_spec"),
                                    },
                                )
                        else:
                            store.discard_mutation_receipt(args.request_id)
                        raise
                    store.complete_mutation_receipt(args.request_id, res)
                    if args.wait:
                        res = wm.wait_worker(
                            res["worker"]["worker_id"],
                            timeout_sec=args.timeout_sec,
                            launch_spec=res.get("launch_spec"),
                        )
                        store.complete_mutation_receipt(args.request_id, res)
            if args.dry_run:
                spec = res["launch_spec"]
                _print_output(
                    res,
                    as_json=as_json,
                    human_text=f"Dry-run [{spec['adapter']}@{spec['host']}]: {' '.join(spec['exec_command'])}",
                )
            else:
                out_res = dict(res, replayed=True) if replayed else res
                w = res.get("worker") if isinstance(res.get("worker"), dict) else {}
                d = res.get("dispatch") if isinstance(res.get("dispatch"), dict) else {}
                w_id = w.get("worker_id", "-")
                w_status = w.get("status", "unknown")
                w_adapter = w.get("adapter", "-")
                w_host = w.get("host", "-")
                w_pid = w.get("pid")
                d_id = d.get("dispatch_id", "-")
                d_status = d.get("status", "unknown")
                wait_timed_out = bool(args.wait and res.get("wait_timed_out"))
                if wait_timed_out:
                    human_text = (
                        f"{'Replayed' if replayed else 'Started'} worker {w_id} [{w_status}] "
                        f"(dispatch={d_id}, dispatch_status={d_status}, "
                        f"adapter={w_adapter}, host={w_host}, pid={w_pid})\n"
                        f"Warning: --wait deadline exceeded before worker/dispatch settled "
                        f"(worker={w_status}, dispatch={d_status})."
                    )
                else:
                    human_text = (
                        f"{'Replayed' if replayed else 'Started'} worker {w_id} [{w_status}] "
                        f"(dispatch={d_id}, adapter={w_adapter}, host={w_host}, pid={w_pid})"
                    )
                _print_output(
                    out_res,
                    as_json=as_json,
                    human_text=human_text,
                )
                return 1 if wait_timed_out else 0
            return 0
        if action == "list":
            wm.refresh_active_workers(run_id=args.run_id)
            workers = store.list_workers(run_id=args.run_id, status=args.status)
            enriched: list[dict[str, Any]] = []
            for w in workers:
                proc_info = _inspect_worker_for_status(w)
                pid_alive = proc_info["leader_alive"]
                pgid_alive = proc_info["pgid_alive"]
                sup_alive = is_pid_alive(w.get("supervisor_pid"))
                liveness = compute_worker_liveness(
                    w, pid_alive=pid_alive, sup_alive=sup_alive, pgid_alive=pgid_alive
                )
                next_action = compute_worker_next_action(
                    w, liveness=liveness, pid_alive=pid_alive, pgid_alive=pgid_alive,
                    dispatch=store.get_dispatch(w["dispatch_id"]) if liveness == "exited" else None,
                )
                item = dict(w)
                item["pid_alive"] = pid_alive
                item["pgid_alive"] = pgid_alive
                item["liveness"] = liveness
                item["next_action"] = next_action
                enriched.append(item)
            table = _format_table(
                ["WORKER_ID", "DISPATCH_ID", "ADAPTER", "HOST", "STATUS", "LIVENESS", "PID"],
                [
                    [
                        w["worker_id"],
                        w["dispatch_id"],
                        w["adapter"],
                        w["host"],
                        w["status"],
                        w["liveness"],
                        str(w["pid"] if w["pid"] is not None else "-"),
                    ]
                    for w in enriched
                ],
            )
            _print_output({"workers": enriched}, as_json=as_json, human_text=table)
            return 0
        if action == "status":
            link = store.get_ssh_dispatch_link(args.target)
            if link is not None:
                _print_output(ssh_dispatch.ssh_dispatch_operation(store, link, "status"), as_json=as_json)
                return 0
            st = wm.refresh_worker(args.target)
            w = st["worker"]
            next_str = " ".join(st["next_action"]) if st.get("next_action") else "none"
            term_flag = " | Termination Pending: True" if w.get("termination_pending") else ""
            text = (
                f"Worker {w['worker_id']} [{w['status']}] (dispatch={w['dispatch_id']})\n"
                f"Adapter: {w['adapter']} | Host: {w['host']} | PID: {w['pid']} "
                f"(alive={st['pid_alive']}, pgid_alive={st['pgid_alive']}, liveness={st['liveness']}){term_flag}\n"
                f"Stalled: {st['stalled']} | Last Heartbeat: {w['last_heartbeat_at'] or '-'} | Next: {next_str}\n"
                f"Log: {w['log_file']} ({st['log_size']} bytes) | Receipt: {st['has_receipt']}"
            )
            _print_output(st, as_json=as_json, human_text=text)
            return 0
        if action == "read":
            data = wm.read_worker(
                args.target,
                tail=args.tail,
                cursor=args.cursor,
                max_bytes=args.max_bytes,
            )
            cursor_note = (
                f", cursor={data['cursor']}..{data['next_cursor']}/{data['byte_size']}"
                if data["cursor"] is not None
                else f", next_cursor={data['next_cursor']}"
            )
            header = (
                f"Worker {data['worker']['worker_id']} [{data['worker']['status']}] "
                f"— log: {data['log_file']} ({data['log_lines']} lines{cursor_note})"
            )
            body = data["log_tail"] or "(log empty)"
            _print_output(data, as_json=as_json, human_text=f"{header}\n---\n{body}")
            return 0
        if action == "stop":
            link = store.get_ssh_dispatch_link(args.target)
            if link is not None:
                _print_output(ssh_dispatch.ssh_dispatch_operation(store, link, "stop", reason=args.reason), as_json=as_json)
                return 0
            w = wm.stop_worker(args.target, reason=args.reason)
            text = f"Stopped worker {w['worker_id']} [{w['status']}]"
            if w.get("warning"):
                text = f"{text}\nWarning: {w['warning']}"
            _print_output(w, as_json=as_json, human_text=text)
            return 0
        if action == "abandon":
            res = wm.abandon_worker(args.target, reason=args.reason)
            w = res["worker"]
            _print_output(
                res,
                as_json=as_json,
                human_text=f"Worker {w['worker_id']} [{w['status']}]\nWarning: {res['warning']}",
            )
            return 0
        if action == "release":
            w = wm.release_worker(args.target)
            _print_output(w, as_json=as_json, human_text=f"Released worker {w['worker_id']} at {w['released_at']}")
            return 0

    if group == "msg":
        if action == "send":
            resolved_run = _resolve_env_arg(args.run_id, "MAO_RUN_ID", "--run")
            assert resolved_run is not None
            env_run = (os.environ.get("MAO_RUN_ID") or "").strip() or None
            same_env_run = args.run_id is None or (env_run is not None and resolved_run == env_run)
            resolved_sender = (
                args.sender
                or ((os.environ.get("MAO_DISPATCH_ID") or "").strip() if same_env_run else "")
                or DEFAULT_COORDINATOR_RECIPIENT
            )
            body_text = _read_text_or_file(
                args.body,
                args.body_file,
                text_flag="--body",
                file_flag="--body-file",
                required=False,
                default="",
            )
            payload_obj: dict[str, Any] = {}
            if args.payload:
                try:
                    parsed = json.loads(args.payload)
                except json.JSONDecodeError as exc:
                    raise ValidationError(f"Invalid JSON in --payload: {exc}") from exc
                if not isinstance(parsed, dict):
                    raise ValidationError("--payload must be a JSON object")
                payload_obj = parsed
            req_payload = {
                "run_id": resolved_run,
                "kind": args.kind,
                "recipient": args.recipient,
                "sender": resolved_sender,
                "task_id": args.task_id,
                "dispatch_id": args.dispatch_id,
                "subject": args.subject,
                "body": body_text,
                "payload": payload_obj,
                "thread_id": args.thread_id,
                "reply_to": args.reply_to,
            }
            msg, replayed = store.execute_idempotent(
                args.request_id,
                "msg.send",
                req_payload,
                lambda: store.send_message(
                    run_id=resolved_run,
                    kind=args.kind,
                    recipient=args.recipient,
                    sender=resolved_sender,
                    task_id=args.task_id,
                    dispatch_id=args.dispatch_id,
                    subject=args.subject,
                    body=body_text,
                    payload=payload_obj,
                    thread_id=args.thread_id,
                    reply_to=args.reply_to,
                ),
            )
            out_msg = dict(msg, replayed=True) if replayed else msg
            _print_output(
                out_msg,
                as_json=as_json,
                human_text=f"{'Replayed' if replayed else 'Sent'} {msg['kind']} message {msg['message_id']} -> {msg['recipient']}",
            )
            return 0
        if action == "list":
            kinds = _parse_csv_list(args.kind) if args.kind else None
            msgs = store.list_messages(
                run_id=args.run_id,
                recipient=args.recipient,
                kinds=kinds,
                unacked_only=args.unacked_only,
                limit=args.limit,
            )
            table = _format_table(
                ["MESSAGE_ID", "KIND", "TO", "ACKED", "SUBJECT"],
                [
                    [
                        m["message_id"],
                        m["kind"],
                        m["recipient"],
                        "yes" if m["acked_at"] else "no",
                        m["subject"] or m["body"][:40],
                    ]
                    for m in msgs
                ],
            )
            _print_output({"messages": msgs}, as_json=as_json, human_text=table)
            return 0
        if action == "ack":
            acked = store.ack_messages(args.message_ids, acked_by=args.acked_by)
            _print_output(
                {"acked": acked},
                as_json=as_json,
                human_text=f"Acknowledged {len(acked)} message(s): {', '.join(m['message_id'] for m in acked)}",
            )
            return 0
        if action == "ask":
            _validate_wait_params(args.timeout, args.poll_interval)
            has_new = args.question is not None or args.question_file is not None
            has_resume = args.resume is not None
            if has_new == has_resume:
                raise ValidationError("Provide either (--question / --question-file) or --resume <id>, not both.")
            if has_resume and args.options:
                raise ValidationError("--options cannot be combined with --resume")

            replayed = False
            if has_resume:
                q_obj = store.get_question(args.resume)
                msg_obj = None
                should_wait = True
            else:
                resolved_run = _resolve_env_arg(args.run_id, "MAO_RUN_ID", "--run")
                assert resolved_run is not None
                env_run = (os.environ.get("MAO_RUN_ID") or "").strip() or None
                env_task = (os.environ.get("MAO_TASK_ID") or "").strip() or None
                same_env_run = args.run_id is None or (env_run is not None and resolved_run == env_run)
                if args.task_id is not None and str(args.task_id).strip():
                    resolved_task: str | None = str(args.task_id).strip()
                elif same_env_run:
                    resolved_task = env_task
                else:
                    resolved_task = None
                same_env_task = args.task_id is None or (
                    env_task is not None and resolved_task == env_task
                )
                if args.dispatch_id is not None and str(args.dispatch_id).strip():
                    resolved_dispatch: str | None = str(args.dispatch_id).strip()
                elif same_env_run and same_env_task:
                    resolved_dispatch = (os.environ.get("MAO_DISPATCH_ID") or "").strip() or None
                else:
                    resolved_dispatch = None
                resolved_asker = args.asker or resolved_dispatch or "worker"
                q_text = _read_text_or_file(
                    args.question,
                    args.question_file,
                    text_flag="--question",
                    file_flag="--question-file",
                    required=True,
                )
                opts = _parse_options_arg(args.options)
                req_payload = {
                    "run_id": resolved_run,
                    "question": q_text,
                    "asker": resolved_asker,
                    "recipient": args.recipient,
                    "task_id": resolved_task,
                    "dispatch_id": resolved_dispatch,
                    "options": opts,
                }
                res_ask, replayed = store.execute_idempotent(
                    args.request_id,
                    "msg.ask",
                    req_payload,
                    lambda: store.ask_question(
                        run_id=resolved_run,
                        question=q_text,
                        asker=resolved_asker,
                        recipient=args.recipient,
                        task_id=resolved_task,
                        dispatch_id=resolved_dispatch,
                        options=opts,
                    ),
                )
                q_obj = res_ask["question"]
                msg_obj = res_ask["message"]
                should_wait = bool(args.wait)

            timed_out = False
            if should_wait and q_obj["status"] == "pending":
                deadline = time.monotonic() + max(0.0, args.timeout)
                while True:
                    q_obj = store.get_question(q_obj["question_id"])
                    if q_obj["status"] != "pending":
                        break
                    if time.monotonic() >= deadline:
                        timed_out = True
                        break
                    time.sleep(min(max(0.05, args.poll_interval), max(0.0, deadline - time.monotonic())))

            out_ask: dict[str, Any] = {
                "question": q_obj,
                "answer": q_obj["answer_body"],
                "timed_out": timed_out,
            }
            if msg_obj is not None:
                out_ask["message"] = msg_obj
            if replayed:
                out_ask["replayed"] = True

            if q_obj["status"] == "answered":
                htext = f"Answered ({q_obj['question_id']}): {q_obj['answer_body']}"
            elif q_obj["status"] == "closed":
                htext = f"Question {q_obj['question_id']} closed without answer."
            elif timed_out:
                htext = f"Question {q_obj['question_id']} still pending (timed out; resume with --resume {q_obj['question_id']})."
            else:
                htext = f"Asked question {q_obj['question_id']} (message={q_obj['message_id']})"
            _print_output(out_ask, as_json=as_json, human_text=htext)
            return 0
        if action == "reply":
            body_text = _read_text_or_file(
                args.body,
                args.body_file,
                text_flag="--body",
                file_flag="--body-file",
                required=True,
            )
            res_reply = store.answer_question(
                args.question_id, body_text, answered_by=args.answered_by
            )
            q_ans = res_reply["question"]
            _print_output(
                res_reply,
                as_json=as_json,
                human_text=f"Replied to {q_ans['question_id']} (message={res_reply['message']['message_id']})",
            )
            return 0
        if action == "questions":
            qs = store.list_questions(
                run_id=args.run_id, dispatch_id=args.dispatch_id, status=args.status
            )
            table = _format_table(
                ["QUESTION_ID", "STATUS", "ASKER", "DISPATCH", "QUESTION"],
                [
                    [
                        q["question_id"],
                        q["status"],
                        q["asker"],
                        q["dispatch_id"] or "-",
                        q["question"][:50],
                    ]
                    for q in qs
                ],
            )
            _print_output({"questions": qs}, as_json=as_json, human_text=table)
            return 0

    if group == "check":
        _validate_wait_params(args.timeout, args.poll_interval)
        ack_ids = _parse_csv_list(args.ack)
        types = _parse_csv_list(args.types) if args.types else None
        deadline = time.monotonic() + max(0.0, args.timeout)
        acked_first: list[dict[str, Any]] = []
        first_iter = True
        timed_out = False
        has_more = False
        while True:
            wm.refresh_active_workers(run_id=args.run_id)
            res = store.check_inbox(
                run_id=args.run_id,
                recipient=args.recipient,
                types=types,
                ack_ids=ack_ids if first_iter else None,
                include_heartbeats=args.include_heartbeats,
                auto_ack=args.auto_ack,
                limit=args.limit,
            )
            if first_iter:
                acked_first = res["acked"]
                first_iter = False
            messages = res["messages"]
            has_more = bool(res.get("has_more", False))
            if messages or not args.wait:
                break
            if time.monotonic() >= deadline:
                timed_out = True
                break
            time.sleep(min(max(0.05, args.poll_interval), max(0.0, deadline - time.monotonic())))
        out = {
            "acked": acked_first,
            "messages": messages,
            "has_more": has_more,
            "timed_out": timed_out,
        }
        table = _format_table(
            ["MESSAGE_ID", "KIND", "TASK", "DISPATCH", "SUBJECT"],
            [
                [
                    m["message_id"],
                    m["kind"],
                    m["task_id"] or "-",
                    m["dispatch_id"] or "-",
                    m["subject"] or m["body"][:50],
                ]
                for m in messages
            ],
        )
        _print_output(out, as_json=as_json, human_text=table)
        return 0

    if group == "gate":
        if action == "create":
            opts = _parse_options_arg(args.options)
            req_payload = {
                "task_id": args.task_id,
                "question": args.question,
                "options": opts,
                "category": args.category,
                "gate_id": args.gate_id,
            }
            gate, replayed = store.execute_idempotent(
                args.request_id,
                "gate.create",
                req_payload,
                lambda: store.create_gate(
                    task_id=args.task_id,
                    question=args.question,
                    options=opts,
                    category=args.category,
                    gate_id=args.gate_id,
                ),
            )
            out_gate = dict(gate, replayed=True) if replayed else gate
            _print_output(
                out_gate,
                as_json=as_json,
                human_text=f"{'Replayed' if replayed else 'Created'} gate {gate['gate_id']} blocking task {gate['task_id']} ({gate['category']})",
            )
            return 0
        if action == "list":
            gates = store.list_gates(run_id=args.run_id, task_id=args.task_id, status=args.status)
            table = _format_table(
                ["GATE_ID", "TASK_ID", "STATUS", "CATEGORY", "QUESTION"],
                [
                    [g["gate_id"], g["task_id"], g["status"], g["category"], g["question"][:50]]
                    for g in gates
                ],
            )
            _print_output({"gates": gates}, as_json=as_json, human_text=table)
            return 0
        if action == "show":
            gate = store.get_gate(args.gate_id)
            text = (
                f"Gate {gate['gate_id']} [{gate['status']}] ({gate['category']})\n"
                f"Task: {gate['task_id']} | Run: {gate['run_id']}\n"
                f"Question: {gate['question']}\n"
                f"Options: {gate['options'] or '(free-form)'}\n"
                f"Resolution: {gate['resolution'] or '(unresolved)'}"
            )
            _print_output(gate, as_json=as_json, human_text=text)
            return 0
        if action == "resolve":
            res = store.resolve_gate(
                gate_id=args.gate_id,
                resolution=args.resolution,
                resolved_by=args.resolved_by,
                notes=args.notes,
                allow_custom=args.allow_custom,
            )
            g = res["gate"]
            _print_output(
                res,
                as_json=as_json,
                human_text=(
                    f"Resolved gate {g['gate_id']} -> '{g['resolution']}' "
                    f"(task {g['task_id']} is now {res['task_status']})"
                ),
            )
            return 0

    if group == "receipt":
        if action == "record":
            resolved_dispatch = _resolve_env_arg(
                args.dispatch_id, "MAO_DISPATCH_ID", "--dispatch"
            )
            assert resolved_dispatch is not None
            summary_text = _read_text_or_file(
                args.summary,
                args.summary_file,
                text_flag="--summary",
                file_flag="--summary-file",
                required=True,
            )
            resolved_launch_token: str | None = args.launch_token
            if resolved_launch_token is None:
                env_disp = (os.environ.get("MAO_DISPATCH_ID") or "").strip()
                env_tok = (os.environ.get("MAO_LAUNCH_TOKEN") or "").strip()
                if env_tok and (args.dispatch_id is None or env_disp == resolved_dispatch):
                    resolved_launch_token = env_tok
            files = _parse_csv_list(args.files_changed)
            req_payload = {
                "dispatch_id": resolved_dispatch,
                "outcome": args.outcome,
                "summary": summary_text,
                "files_changed": files,
                "remaining_work": args.remaining,
                "launch_token": resolved_launch_token,
            }
            res, replayed = store.execute_idempotent(
                args.request_id,
                "receipt.record",
                req_payload,
                lambda: store.record_receipt(
                    dispatch_id=resolved_dispatch,
                    outcome=args.outcome,
                    summary=summary_text,
                    files_changed=files,
                    remaining_work=args.remaining,
                    launch_token=resolved_launch_token,
                ),
            )
            out_res = dict(res, replayed=True) if replayed else dict(res)
            if args.write_file:
                disp_for_file = store.get_dispatch(resolved_dispatch)
                _write_receipt_file(
                    Path(args.write_file),
                    out_res["receipt"],
                    launch_token=disp_for_file.get("launch_token"),
                )
                out_res["receipt_file"] = str(Path(args.write_file))
            rcpt = out_res["receipt"]
            unblocked = out_res["unblocked_tasks"]
            _print_output(
                out_res,
                as_json=as_json,
                human_text=(
                    f"{'Replayed' if replayed else 'Recorded'} receipt {rcpt['receipt_id']} "
                    f"[{rcpt['outcome']}] (unblocked tasks: {unblocked or 'none'})"
                ),
            )
            return 0
        if action == "ingest":
            p = Path(args.file_path)
            try:
                rcpt_fd = open_regular_nofollow(p, os.O_RDONLY)
            except FileNotFoundError as exc:
                raise ValidationError(f"Receipt file not found: {p}") from exc
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.EINVAL, errno.EISDIR):
                    raise ValidationError(
                        f"Refused symlink or non-regular receipt file {p}: {exc}",
                        details={"path": str(p), "errno": exc.errno},
                    ) from exc
                raise ValidationError(f"Could not read receipt file {p}: {exc}") from exc
            try:
                raw_text = read_bounded_utf8_fd(
                    rcpt_fd, max_bytes=MAX_RECEIPT_FILE_BYTES, path=p
                )
                raw = json.loads(raw_text)
            except ValidationError:
                raise
            except (json.JSONDecodeError, RecursionError) as exc:
                raise ValidationError(f"Invalid JSON in receipt file {p}: {exc}") from exc
            except OSError as exc:
                raise ValidationError(f"Could not read receipt file {p}: {exc}") from exc
            if not isinstance(raw, dict):
                raise ValidationError("Receipt JSON must be an object")
            file_dispatch = raw.get("dispatch_id")
            if not isinstance(file_dispatch, str) or not file_dispatch.strip():
                raise ValidationError(
                    f"Receipt JSON must include a non-empty 'dispatch_id' matching {args.dispatch_id}"
                )
            if file_dispatch.strip() != args.dispatch_id:
                raise ValidationError(
                    f"Receipt dispatch_id mismatch: expected {args.dispatch_id}, found {file_dispatch}"
                )
            receipt_outcome = raw.get("outcome")
            if not isinstance(receipt_outcome, str) or receipt_outcome not in RECEIPT_OUTCOMES:
                raise ValidationError(
                    f"Receipt JSON 'outcome' must be one of {', '.join(RECEIPT_OUTCOMES)}"
                )
            summary = raw.get("summary")
            if not isinstance(summary, str) or not summary.strip():
                raise ValidationError("Receipt JSON must include a non-empty 'summary' string")
            files_raw = raw.get("files_changed", [])
            if files_raw is None:
                files: list[str] = []
            elif isinstance(files_raw, list) and all(
                isinstance(x, str) and x.strip() for x in files_raw
            ):
                files = [x.strip() for x in files_raw]
            else:
                raise ValidationError(
                    "'files_changed' in receipt JSON must be a list of non-empty strings"
                )
            remaining_raw = raw.get("remaining_work", "")
            if remaining_raw is None:
                remaining = ""
            elif isinstance(remaining_raw, str):
                remaining = remaining_raw
            else:
                raise ValidationError("'remaining_work' in receipt JSON must be a string")
            raw_launch_token = raw.get("launch_token")
            launch_token: str | None = None
            if raw_launch_token is not None:
                if not isinstance(raw_launch_token, str) or not raw_launch_token.strip():
                    raise ValidationError(
                        "'launch_token' in receipt JSON must be a non-empty string when provided"
                    )
                launch_token = raw_launch_token.strip()
            res = store.record_receipt(
                dispatch_id=args.dispatch_id,
                outcome=receipt_outcome,
                summary=summary.strip(),
                files_changed=files,
                remaining_work=remaining,
                launch_token=launch_token,
            )
            _print_output(
                res,
                as_json=as_json,
                human_text=f"Ingested receipt {res['receipt']['receipt_id']} [{res['receipt']['outcome']}]",
            )
            return 0
        if action == "show":
            rcpt = store.get_receipt(args.dispatch_id)
            text = (
                f"Receipt {rcpt['receipt_id']} [{rcpt['outcome']}] ({rcpt['verification_status']})\n"
                f"Dispatch: {rcpt['dispatch_id']} | Task: {rcpt['task_id']}\n"
                f"Summary: {rcpt['summary']}\n"
                f"Files Changed: {rcpt['files_changed']}\n"
                f"Remaining Work: {rcpt['remaining_work'] or '-'}"
            )
            _print_output(rcpt, as_json=as_json, human_text=text)
            return 0
        if action == "list":
            rcpts = store.list_receipts(run_id=args.run_id, task_id=args.task_id)
            table = _format_table(
                ["RECEIPT_ID", "DISPATCH_ID", "OUTCOME", "VERIFIED", "SUMMARY"],
                [
                    [
                        r["receipt_id"],
                        r["dispatch_id"],
                        r["outcome"],
                        r["verification_status"],
                        r["summary"][:45],
                    ]
                    for r in rcpts
                ],
            )
            _print_output({"receipts": rcpts}, as_json=as_json, human_text=table)
            return 0
    if group == "request":
        if action == "show":
            req = store.get_mutation_receipt(args.request_id)
            text = (
                f"Request {req['request_id']} [{req['state']}] ({req['method']})\n"
                f"Payload Hash: {req['payload_hash']}\n"
                f"Created: {req['created_at']} | Updated: {req['updated_at']}"
            )
            _print_output(req, as_json=as_json, human_text=text)
            return 0
        if action == "list":
            reqs = store.list_mutation_receipts(limit=args.limit)
            table = _format_table(
                ["REQUEST_ID", "METHOD", "STATE", "UPDATED_AT"],
                [[r["request_id"], r["method"], r["state"], r["updated_at"]] for r in reqs],
            )
            _print_output({"requests": reqs}, as_json=as_json, human_text=table)
            return 0

    raise ValidationError("No command provided. Run 'mao --help' for usage.")


_FINISH_NOTES_PLACEHOLDER = "<describe your independent verification>"


def _complete_single_task_run(store: MaoStore, run_id: str) -> bool:
    if store.get_run(run_id)["status"] == "completed":
        return True
    if len(store.list_tasks(run_id=run_id)) == 1:
        try:
            return store.complete_run(run_id)["status"] == "completed"
        except ConflictError:
            pass
    return False


def finish_dispatch(state_dir: Path, dispatch_id: str, *, notes: str, seal: str) -> dict[str, Any]:
    from mao.contracts import _coordinator_only

    _coordinator_only("Dispatch finish requires a coordinator process")
    if not notes.strip():
        raise ValidationError("Provide non-empty --notes with your verification evidence")
    if notes.strip() == _FINISH_NOTES_PLACEHOLDER:
        raise ValidationError("Replace the --notes placeholder with your independent verification evidence")
    outcome.require_digest(seal, "seal")

    store = open_store(state_dir)
    dispatch = store.get_dispatch(dispatch_id)
    ssh_link = store.get_ssh_dispatch_link(dispatch_id)
    if ssh_link is not None:
        finished = ssh_dispatch.ssh_dispatch_operation(store, ssh_link, "finish", seal=seal, notes=notes)
        return {**finished, "run_completed": _complete_single_task_run(store, dispatch["run_id"])}

    with store._connect(write=True):
        finished = store.finish_outcome_dispatch(dispatch_id, seal=seal, notes=notes)
        return {**finished, "run_completed": _complete_single_task_run(store, dispatch["run_id"])}


def _sanitize_slug(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "-", raw.strip()).strip("-._")
    return cleaned[:48] if cleaned else "quick"


def _dispatch_quick_observe(store: MaoStore, dispatch_id: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    try:
        try:
            store.get_outcome(dispatch_id)
        except (NotFoundError, BlockedError):
            store.ingest_outcome(dispatch_id)
        store.collect_outcome(dispatch_id)
        return store.get_outcome(dispatch_id), None
    except MaoError as exc:
        return None, {"code": exc.code, "message": exc.message, "details": exc.details}


def _dispatch_quick(args: argparse.Namespace, store: MaoStore, wm: WorkerManager) -> dict[str, Any]:
    from mao.contracts import _coordinator_only

    _coordinator_only("Dispatch quick requires a coordinator process")
    if args.sandbox == "read-only" and args.protocol_mode == "minimal":
        raise ValidationError("Minimal protocol requires a writable report launch; use --protocol standard for read-only Codex")

    if args.brief is not None:
        brief_path = Path(args.brief).expanduser().resolve()
        if not brief_path.is_file():
            raise ValidationError(f"Brief file not found: {brief_path}")
        task_dir = Path(args.task_dir).expanduser().resolve() if args.task_dir else brief_path.parent
        slug = _sanitize_slug(args.slug or task_dir.name)
    else:
        prompt_text = str(args.prompt)
        if not prompt_text.strip() or "\x00" in prompt_text:
            raise ValidationError("--prompt must be a non-empty string without NUL bytes")
        slug = _sanitize_slug(args.slug or "quick")
        if args.task_dir:
            task_dir = Path(args.task_dir).expanduser().resolve()
        else:
            suffix = outcome.digest(args.request_id)[:8] if args.request_id else outcome.digest(f"{slug}:{time.time_ns()}")[:8]
            task_dir = (Path.cwd() / "mao-tasks" / f"{slug}-{suffix}").resolve()
        brief_path = task_dir / "TASK.md"

    state_root = store.state_dir.resolve()
    if task_dir == Path("/tmp").resolve() or task_dir.is_relative_to(state_root) or state_root.is_relative_to(task_dir):
        raise SafetyError(
            "Quick task directory must be separate from state_dir and not /tmp itself",
            details={"task_dir": str(task_dir), "state_dir": str(state_root)},
        )

    result_path = (
        Path(args.result_file).expanduser().resolve()
        if args.result_file
        else (task_dir / "result.md").resolve()
    )
    if not result_path.is_relative_to(task_dir):
        raise SafetyError(
            "Quick result_file must reside inside task_dir",
            details={"result_file": str(result_path), "task_dir": str(task_dir)},
        )

    if args.dry_run:
        preview_spec = render_launch_spec(
            adapter=args.agent,
            brief_path=str(brief_path),
            dispatch_id=f"quick-{slug}-preview",
            task_id=f"quick-{slug}",
            run_id=args.run_id or f"quick-{slug}",
            task_dir=str(task_dir),
            workdir=str(task_dir),
            state_dir=str(store.state_dir),
            host="local",
            result_file=str(result_path),
            model=args.model,
            effort=args.effort,
            permission_mode=args.permission_mode,
            sandbox=args.sandbox,
            timeout_sec=args.timeout_sec,
            stall_timeout_sec=args.stall_timeout_sec,
            binary=args.binary,
            prompt_prefix=args.prompt_prefix,
            validate_brief_exists=args.brief is not None,
            protocol_mode=args.protocol_mode,
            include_effects=False,
            required_outcomes=task_profiles.render_profile("report", f"ws-quick-{slug}")["required_outcomes"],
        )
        return {
            "dry_run": True,
            "protocol_mode": args.protocol_mode,
            "task_dir": str(task_dir),
            "brief_path": str(brief_path),
            "result_file": str(result_path),
            "launch_spec": preview_spec.to_dict(),
        }

    req_payload = {
        "agent": args.agent,
        "brief": str(brief_path) if args.brief is not None else None,
        "prompt": args.prompt,
        "task_dir": str(task_dir),
        "result_file": str(result_path),
        "slug": slug,
        "run_id": args.run_id,
        "protocol_mode": args.protocol_mode,
        "model": args.model,
        "effort": args.effort,
        "permission_mode": args.permission_mode,
        "sandbox": args.sandbox,
        "binary": args.binary,
        "prompt_prefix": args.prompt_prefix,
        "timeout_sec": args.timeout_sec,
        "stall_timeout_sec": args.stall_timeout_sec,
    }

    replayed = False
    if args.request_id is not None:
        req_state, cached_res = store.begin_mutation_receipt(
            args.request_id, "dispatch.quick", req_payload,
        )
        if req_state == "completed":
            assert cached_res is not None
            res = dict(cached_res)
            replayed = True
            if args.wait and isinstance(res.get("worker"), dict) and res["worker"].get("worker_id"):
                waited = wm.wait_worker(
                    res["worker"]["worker_id"],
                    timeout_sec=args.timeout_sec,
                    launch_spec=res.get("launch_spec"),
                )
                res.update(waited)
                worker = res.get("worker") or {}
                if (
                    not res.get("wait_timed_out")
                    and worker.get("status") == "exited"
                    and worker.get("exit_code") == 0
                    and worker.get("termination_reason") == "normal_exit"
                ):
                    obs, obs_err = _dispatch_quick_observe(store, res["dispatch_id"])
                    if obs is not None:
                        res["outcome"] = obs
                    if obs_err is not None:
                        res["outcome_error"] = obs_err
                store.complete_mutation_receipt(args.request_id, res)
            return dict(res, replayed=True)

    registered_worker_id: list[str] = []
    try:
        if args.prompt is not None:
            task_dir.mkdir(parents=True, exist_ok=True)
            brief_fd = open_regular_nofollow(
                brief_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600, harden_mode=0o600,
            )
            with os.fdopen(brief_fd, "w", encoding="utf-8") as fh:
                fh.write(args.prompt if args.prompt.endswith("\n") else args.prompt + "\n")

        if args.run_id:
            run = store.get_run(args.run_id)
            if run["status"] != "active":
                raise ConflictError(f"Run {args.run_id!r} is not active (status={run['status']!r})")
            run_id = run["run_id"]
        else:
            run = store.create_run(name=f"quick-{slug}", objective=f"Quick report task: {slug}")
            run_id = run["run_id"]

        task = store.create_task(
            run_id=run_id,
            slug=slug,
            brief_path=str(brief_path),
            task_dir=str(task_dir),
            result_file=str(result_path),
        )
        task_id = task["task_id"]
        workspace_id = f"ws-{task_id}"
        spec = task_profiles.render_profile("report", workspace_id)
        store.set_task_spec(task_id, spec)
        store.register_workspace(workspace_id, "task_dir", str(task_dir))

        def _on_registered(wrk: dict[str, Any], _disp: dict[str, Any], _spec: dict[str, Any]) -> None:
            registered_worker_id.append(wrk["worker_id"])

        launch_res = wm.start_worker(
            task_id,
            adapter=args.agent,
            model=args.model,
            effort=args.effort,
            permission_mode=args.permission_mode,
            sandbox=args.sandbox,
            timeout_sec=args.timeout_sec,
            stall_timeout_sec=args.stall_timeout_sec,
            result_file=str(result_path),
            workspace_id=workspace_id,
            binary=args.binary,
            prompt_prefix=args.prompt_prefix,
            protocol_mode=args.protocol_mode,
            wait=False,
            on_worker_registered=_on_registered,
        )
        dispatch_id = launch_res["dispatch"]["dispatch_id"]
        res = {
            "run_id": run_id,
            "task_id": task_id,
            "dispatch_id": dispatch_id,
            "workspace_id": workspace_id,
            "task_dir": str(task_dir),
            "brief_path": str(brief_path),
            "result_file": str(result_path),
            "protocol_mode": args.protocol_mode,
            **launch_res,
            "next_command": ["mao", "dispatch", "accept", dispatch_id, "--notes", "<verification>", "--json"],
        }
        if args.request_id is not None:
            store.complete_mutation_receipt(args.request_id, res)
    except BaseException:
        if args.request_id is not None and not registered_worker_id:
            store.discard_mutation_receipt(args.request_id)
        raise

    if args.wait:
        waited = wm.wait_worker(
            res["worker"]["worker_id"],
            timeout_sec=args.timeout_sec,
            launch_spec=res.get("launch_spec"),
        )
        res.update(waited)
        worker = res.get("worker") or {}
        if (
            not res.get("wait_timed_out")
            and worker.get("status") == "exited"
            and worker.get("exit_code") == 0
            and worker.get("termination_reason") == "normal_exit"
        ):
            obs, obs_err = _dispatch_quick_observe(store, dispatch_id)
            if obs is not None:
                res["outcome"] = obs
            if obs_err is not None:
                res["outcome_error"] = obs_err
        if args.request_id is not None:
            store.complete_mutation_receipt(args.request_id, res)

    return dict(res, replayed=True) if replayed else res


def _dispatch_accept(args: argparse.Namespace, store: MaoStore) -> dict[str, Any]:
    from mao.contracts import _coordinator_only

    _coordinator_only("Dispatch accept requires a coordinator process")
    notes = args.notes
    if not notes.strip():
        raise ValidationError("Provide non-empty --notes with your verification evidence")
    if notes.strip() == _FINISH_NOTES_PLACEHOLDER:
        raise ValidationError("Replace the --notes placeholder with your independent verification evidence")

    dispatch_id = args.dispatch_id
    dispatch = store.get_dispatch(dispatch_id)
    if store.get_ssh_dispatch_link(dispatch_id) is not None:
        raise ValidationError(
            "Managed SSH dispatches require the remote observe/review/finish flow; see docs/workflows.md"
        )

    effective_notes = notes.strip()
    contract_summary: dict[str, Any] | None = None
    if args.contract_id:
        contract = show_contract(store, args.contract_id)
        if contract["task_id"] != dispatch["task_id"]:
            raise ValidationError(
                f"Contract {args.contract_id!r} belongs to task {contract['task_id']!r}, "
                f"not dispatch task {dispatch['task_id']!r}"
            )
        if contract.get("dispatch_id") not in (None, dispatch_id):
            raise ValidationError(
                f"Contract {args.contract_id!r} is bound to dispatch {contract['dispatch_id']!r}, not {dispatch_id!r}"
            )
        rechecked = recheck_contract(store, args.contract_id)
        if rechecked.get("verdict") != "verified":
            raise ConflictError(
                f"Contract {args.contract_id!r} is not verified after recheck (verdict={rechecked.get('verdict')!r})",
                details={"contract": rechecked},
            )
        contract_summary = {
            "contract_id": args.contract_id,
            "verdict": rechecked["verdict"],
            "contract_hash": contract.get("contract_hash"),
        }
        effective_notes = f"{effective_notes} [contract={args.contract_id} verified]"

    try:
        store.get_outcome(dispatch_id)
    except (NotFoundError, BlockedError):
        store.ingest_outcome(dispatch_id)

    store.collect_outcome(dispatch_id)
    evidence = store.get_outcome(dispatch_id)
    subject_digest = evidence["subject_digest"]
    has_passing_review = any(
        r["check_id"] == args.check
        and r["subject_digest"] == subject_digest
        and r["verdict"] == "pass"
        for r in evidence.get("reviews", [])
    )
    if not has_passing_review:
        store.review_outcome(
            dispatch_id,
            args.check,
            subject_digest,
            args.reviewer,
            "pass",
            notes=effective_notes,
        )
        evidence = store.get_outcome(dispatch_id)

    seal = evidence.get("candidate_seal")
    if not seal:
        raise ConflictError(
            "Accept did not produce a candidate_seal; confirm worker receipt or minimal report eligibility"
        )

    with store._connect(write=True):
        finished = store.finish_outcome_dispatch(dispatch_id, seal=seal, notes=effective_notes)
        run_completed = _complete_single_task_run(store, dispatch["run_id"])

    result = {
        **finished,
        "subject_digest": evidence["subject_digest"],
        "run_completed": run_completed,
    }
    if contract_summary is not None:
        result["contract"] = contract_summary
    return result


def main(argv: Sequence[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    pre_json = _argv_has_flag(raw_argv, "--json")
    pre_debug = _argv_has_flag(raw_argv, "--debug")

    parser = _build_parser()
    try:
        args = parser.parse_args(raw_argv)
    except _CliUsageError as exc:
        if pre_json:
            _emit_error(as_json=True, code="usage_error", message=exc.message)
        else:
            if exc.usage:
                sys.stderr.write(exc.usage)
            print(f"{parser.prog}: error: {exc.message}", file=sys.stderr)
        return 2

    as_json = bool(getattr(args, "json", pre_json))
    debug = bool(getattr(args, "debug", pre_debug))

    if args.version:
        _print_output(
            {"name": "mao", "version": __version__, "capabilities": CAPABILITIES},
            as_json=as_json, human_text=f"mao {__version__}",
        )
        return 0

    if not args.group:
        if as_json:
            _emit_error(as_json=True, code="usage_error", message="No command specified")
            return 2
        parser.print_help()
        return 0

    try:
        if args.group == "dispatch" and args.action == "ssh-executor":
            raw = sys.stdin.buffer.read(ssh_dispatch.MAX_REQUEST + 1)
            if len(raw) > ssh_dispatch.MAX_REQUEST:
                raise ValidationError("Managed SSH request exceeds its size limit")
            try:
                request = outcome.parse_json(raw.decode("utf-8"))
            except UnicodeError as exc:
                raise ValidationError("Managed SSH requests require UTF-8 JSON") from exc
            _print_output(ssh_dispatch.handle_ssh_request(args.remote_root, request), as_json=True)
            return 0
        if args.group == "workflow":
            result = workflow_cli.handle(args, _routing_file, _resolve_state_dir(getattr(args, "state_dir", None)))
            _print_output(result, as_json=as_json)
            return 0
        if args.group == "plan":
            result = plan(_routing_file(args.requirement), args.strategy_version, _routing_file(args.snapshot))
            print(json.dumps(result, sort_keys=True, allow_nan=False, indent=2))
            return 0
        if args.group == "probe" and getattr(args, "action", None) == "suite":
            return _handle_probe_suite(args, as_json=as_json)
        if args.group == "probe" and args.action == "spec":
            spec = render_probe_spec(
                workspace_id=args.workspace_id, unit_id=args.unit_id, effort=args.effort,
                case_id=args.case_id, probe_run_id=args.probe_run_id, suite_version=args.suite_version,
                suite_file=args.suite_file, expected_sha256=args.expected_sha256,
            )
            print(json.dumps(spec, sort_keys=True, indent=2))
            return 0
        if args.group == "task" and args.action == "profile":
            if args.profile_action == "list":
                result = {"profiles": task_profiles.list_profiles()}
            else:
                result = task_profiles.render_profile(args.profile, args.workspace_id)
            print(json.dumps(result, sort_keys=True, indent=2))
            return 0
        state_dir = _resolve_state_dir(getattr(args, "state_dir", None))
        if args.group == "dispatch" and args.action == "finish":
            result = finish_dispatch(
                state_dir, args.dispatch_id, notes=args.notes, seal=args.seal,
            )
            _print_output(
                result, as_json=as_json,
                human_text=f"Dispatch {result['dispatch_id']} [{result['verification_status']}]",
            )
            return 0
        if (
            args.group == "probe"
            and getattr(args, "action", None) == "plan"
            and not bool(getattr(args, "reserve", False))
        ):
            ro_store = MaoStore.open_readonly(state_dir)
            return _handle_probe(args, ro_store, as_json=as_json)
        if args.group == "registry":
            _print_output(_registry_command(args, state_dir), as_json=as_json)
            return 0
        if args.group == "preflight":
            return _handle_preflight(args, state_dir, as_json=as_json)
        if args.group == "db":
            return _handle_db_command(args, state_dir, as_json=as_json)
        store = MaoStore(state_dir)
        wm = WorkerManager(store)
        return _handle_command(args, store, wm, as_json=as_json)
    except MaoError as exc:
        _emit_error(as_json=as_json, code=exc.code, message=exc.message, details=exc.details)
        return exc.exit_code
    except KeyboardInterrupt:
        if as_json:
            _emit_error(as_json=True, code="interrupted", message="Interrupted")
        else:
            print("Interrupted.", file=sys.stderr)
        return 130
    except sqlite3.Error as exc:
        if debug:
            raise
        _emit_error(
            as_json=as_json,
            code="database_error",
            message=str(exc) or exc.__class__.__name__,
            details={"exception": exc.__class__.__name__},
        )
        return 1
    except OSError as exc:
        if debug:
            raise
        details: dict[str, Any] = {"exception": exc.__class__.__name__}
        if exc.errno is not None:
            details["errno"] = exc.errno
        if exc.filename is not None:
            details["path"] = str(exc.filename)
        _emit_error(
            as_json=as_json,
            code="io_error",
            message=str(exc) or exc.__class__.__name__,
            details=details,
        )
        return 1
    except Exception as exc:
        if debug:
            raise
        _emit_error(
            as_json=as_json,
            code="internal_error",
            message=str(exc) or exc.__class__.__name__,
            details={"exception": exc.__class__.__name__},
        )
        return 1
