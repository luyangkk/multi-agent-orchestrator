"""Dispatch, worker supervision, and receipt CLI commands."""

from __future__ import annotations

import argparse
import errno
import json
import os
from pathlib import Path
import re
import time
from typing import Any

from mao import outcome, ssh_dispatch, task_profiles
from mao._supervisor import is_pid_alive
from mao.adapters import CODEX_SANDBOX_MODES, CODEX_WEB_SEARCH_MODES, PROTOCOL_MODES, render_launch_spec
from mao.cli.common import (
    _format_table, _parse_csv_list, _print_output, _read_text_or_file, _resolve_env_arg,
    _validate_wait_params, open_cli_store,
)
from mao.contracts import recheck_contract, show_contract
from mao.db import MaoStore, open_store
from mao.errors import BlockedError, ConflictError, MaoError, NotFoundError, SafetyError, ValidationError
from mao.models import (
    ADAPTER_NAMES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    MAX_RECEIPT_FILE_BYTES,
    RECEIPT_OUTCOMES,
    WORKER_STATUSES,
    normalize_task_path,
    open_regular_nofollow,
    read_bounded_utf8_fd,
)
from mao.worker import (
    WorkerManager,
    _inspect_worker_for_status,
    compute_worker_liveness,
    compute_worker_next_action,
)


def _open_store(state_dir: Path) -> MaoStore:
    return open_cli_store(state_dir)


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


def add_parsers(
    sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
    *, only_group: str | None = None,
) -> None:
    if only_group is None or only_group == 'dispatch':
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
        p_disp_ssh.add_argument("--web-search", choices=CODEX_WEB_SEARCH_MODES, default=None,
                                help="Codex built-in web search mode (default: disabled).")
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
        p_disp_quick.add_argument("--web-search", choices=CODEX_WEB_SEARCH_MODES, default=None, help="Codex built-in web search mode (default: disabled).")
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
    if only_group is None or only_group == 'worker':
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
        p_wrk_start.add_argument("--web-search", choices=CODEX_WEB_SEARCH_MODES, default=None, help="Codex built-in web search mode (default: disabled).")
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
    if only_group is None or only_group == 'receipt':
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

    web_search = getattr(args, "web_search", None)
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
            web_search=web_search,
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
    if web_search is not None:
        req_payload["web_search"] = web_search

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

        with store._connect(write=True):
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

        def _on_registered(wrk: dict[str, Any], disp: dict[str, Any], launch_spec: dict[str, Any]) -> None:
            registered_worker_id.append(wrk["worker_id"])
            if args.request_id is not None:
                store.checkpoint_mutation_receipt(
                    args.request_id,
                    {
                        "_worker_id": wrk["worker_id"],
                        "_dispatch_id": disp["dispatch_id"],
                        "_launch_spec": launch_spec,
                        "_run_id": run_id,
                        "_task_id": task_id,
                        "_workspace_id": workspace_id,
                    },
                )

        launch_res = wm.start_worker(
            task_id,
            adapter=args.agent,
            model=args.model,
            effort=args.effort,
            permission_mode=args.permission_mode,
            sandbox=args.sandbox,
            web_search=web_search,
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


def handle(args: argparse.Namespace, store: MaoStore, wm: WorkerManager, *, as_json: bool) -> int:
    group = args.group
    action = getattr(args, "action", None)
    if group == "dispatch":
        if action == "ssh":
            _print_output(ssh_dispatch.start_ssh_dispatch(
                store, task_id=args.task_id, host=args.host, remote_root=args.remote_root,
                remote_mao=args.remote_mao, request_id=args.request_id, agent=args.agent,
                spec_version=args.spec_version, model=args.model, effort=args.effort,
                web_search=args.web_search, timeout=args.timeout,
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
            for key in ("sandbox", "web_search", "spec_version", "workspace_id"):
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
                rcpt_fd = open_regular_nofollow(p, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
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

    raise ValidationError(f"Unknown execution command: {group}")
