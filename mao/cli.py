"""Command-line interface for multi-agent-orchestrator (mao)."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Sequence

from mao import __version__
from mao.db import MaoStore
from mao.errors import MaoError, ValidationError
from mao.models import (
    ADAPTER_NAMES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    GATE_CATEGORIES,
    GATE_STATUSES,
    MESSAGE_KINDS,
    RECEIPT_OUTCOMES,
    RUN_STATUSES,
    TASK_STATUSES,
    VERIFICATION_STATUSES,
    WORKER_STATUSES,
)
from mao.worker import WorkerManager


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


def _write_receipt_file(path: Path, receipt: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix.lower() == ".json":
        path.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
        return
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
    path.write_text(content, encoding="utf-8")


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

    parser = argparse.ArgumentParser(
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

    sub = parser.add_subparsers(dest="group")

    # ---- run ----
    p_run = sub.add_parser("run", parents=[common], help="Manage orchestration runs.")
    run_sub = p_run.add_subparsers(dest="action", required=True)

    p_run_create = run_sub.add_parser("create", parents=[common], help="Create a new orchestration run.")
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

    p_task_create = task_sub.add_parser("create", parents=[common], help="Create a task in a run.")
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

    p_task_verify = task_sub.add_parser("verify", parents=[common], help="Record coordinator verification of a task.")
    p_task_verify.add_argument("task_id", help="Task ID.")
    p_task_verify.add_argument(
        "--status",
        choices=VERIFICATION_STATUSES,
        default="verified",
        help="Verification outcome (default: verified).",
    )
    p_task_verify.add_argument("--notes", default="", help="Verification notes / primary-source check summary.")

    # ---- dispatch ----
    p_disp = sub.add_parser("dispatch", parents=[common], help="Inspect or create task dispatches.")
    disp_sub = p_disp.add_subparsers(dest="action", required=True)

    p_disp_create = disp_sub.add_parser("create", parents=[common], help="Create a dispatch attempt for a ready task.")
    p_disp_create.add_argument("--task", dest="task_id", required=True, help="Task ID.")
    p_disp_create.add_argument("--retry-of", default=None, help="Previous dispatch ID being retried.")
    p_disp_create.add_argument("--changes", default="", help="Summary of what changed since prior attempt.")
    p_disp_create.add_argument("--dispatch-id", default=None, help="Explicit dispatch ID.")

    p_disp_list = disp_sub.add_parser("list", parents=[common], help="List dispatches.")
    p_disp_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_disp_list.add_argument("--task", dest="task_id", default=None, help="Filter by task ID.")

    p_disp_show = disp_sub.add_parser("show", parents=[common], help="Show dispatch details and retry chain.")
    p_disp_show.add_argument("dispatch_id", help="Dispatch ID.")

    # ---- worker ----
    p_wrk = sub.add_parser("worker", parents=[common], help="Launch and supervise headless agent workers.")
    wrk_sub = p_wrk.add_subparsers(dest="action", required=True)

    p_wrk_start = wrk_sub.add_parser("start", parents=[common], help="Dispatch and launch a headless worker.")
    p_wrk_start.add_argument("--task", dest="task_id", required=True, help="Task ID to execute.")
    p_wrk_start.add_argument("--agent", choices=ADAPTER_NAMES, required=True, help="Agent adapter.")
    p_wrk_start.add_argument("--host", default="local", help="Execution host: 'local' or SSH host alias.")
    p_wrk_start.add_argument("--workdir", default=None, help="Working directory (defaults to task_dir).")
    p_wrk_start.add_argument("--model", default=None, help="Model override for adapter.")
    p_wrk_start.add_argument("--effort", default=None, help="Reasoning effort level for adapter.")
    p_wrk_start.add_argument("--permission-mode", default=None, help="Adapter permission/execution mode.")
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
        help="Explicitly allow interactive/shell tools normally disabled in headless mode.",
    )
    p_wrk_start.add_argument(
        "--dangerously-skip-permissions",
        action="store_true",
        default=False,
        help="Explicit coordinator opt-in to skip all agent permission checks.",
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
    p_wrk_start.add_argument("--binary", default=None, help="Explicit binary path for claude/agy.")
    p_wrk_start.add_argument("--env-path", default=None, help="Explicit PATH exported on remote SSH hosts.")
    p_wrk_start.add_argument(
        "--prompt-prefix",
        default=None,
        help="Optional prefix prepended to the worker prompt (e.g. '/boost' or '/spawn' as the first token).",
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

    p_wrk_read = wrk_sub.add_parser("read", parents=[common], help="Read worker log tail and result file stats.")
    p_wrk_read.add_argument("target", help="Worker ID or dispatch ID.")
    p_wrk_read.add_argument("--tail", type=int, default=80, help="Number of trailing log lines (default: 80).")

    p_wrk_stop = wrk_sub.add_parser("stop", parents=[common], help="Stop an active worker process.")
    p_wrk_stop.add_argument("target", help="Worker ID or dispatch ID.")
    p_wrk_stop.add_argument("--reason", default="Stopped by coordinator", help="Reason for stopping.")

    p_wrk_release = wrk_sub.add_parser("release", parents=[common], help="Release a finished/stopped worker handle.")
    p_wrk_release.add_argument("target", help="Worker ID or dispatch ID.")

    # ---- msg ----
    p_msg = sub.add_parser("msg", parents=[common], help="Send, list, and acknowledge typed inbox messages.")
    msg_sub = p_msg.add_subparsers(dest="action", required=True)

    p_msg_send = msg_sub.add_parser("send", parents=[common], help="Send a typed message to an inbox.")
    p_msg_send.add_argument("--run", dest="run_id", required=True, help="Run ID.")
    p_msg_send.add_argument("--kind", choices=MESSAGE_KINDS, required=True, help="Message kind.")
    p_msg_send.add_argument(
        "--to",
        dest="recipient",
        default=DEFAULT_COORDINATOR_RECIPIENT,
        help="Recipient (default: coordinator).",
    )
    p_msg_send.add_argument("--from", dest="sender", default="coordinator", help="Sender handle.")
    p_msg_send.add_argument("--task", dest="task_id", default=None, help="Associated task ID.")
    p_msg_send.add_argument("--dispatch", dest="dispatch_id", default=None, help="Associated dispatch ID.")
    p_msg_send.add_argument("--subject", default="", help="Short message subject.")
    p_msg_send.add_argument("--body", default="", help="Message body.")
    p_msg_send.add_argument("--payload", default=None, help="Optional JSON object payload.")

    p_msg_list = msg_sub.add_parser("list", parents=[common], help="List inbox messages.")
    p_msg_list.add_argument("--run", dest="run_id", default=None, help="Filter by run ID.")
    p_msg_list.add_argument("--to", dest="recipient", default=None, help="Filter by recipient.")
    p_msg_list.add_argument("--kind", action="append", default=None, help="Filter by kind (repeatable/CSV).")
    p_msg_list.add_argument("--unacked-only", action="store_true", default=False, help="Show only unacked messages.")

    p_msg_ack = msg_sub.add_parser("ack", parents=[common], help="Acknowledge one or more message IDs.")
    p_msg_ack.add_argument("message_ids", nargs="+", help="Message ID(s) to acknowledge.")
    p_msg_ack.add_argument("--by", dest="acked_by", default="coordinator", help="Actor acknowledging messages.")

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

    # ---- gate ----
    p_gate = sub.add_parser("gate", parents=[common], help="Manage decision gates that block tasks.")
    gate_sub = p_gate.add_subparsers(dest="action", required=True)

    p_gate_create = gate_sub.add_parser("create", parents=[common], help="Create an open gate blocking a task.")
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
    p_rcpt = sub.add_parser("receipt", parents=[common], help="Record, ingest, inspect, and verify completion receipts.")
    rcpt_sub = p_rcpt.add_subparsers(dest="action", required=True)

    p_rcpt_record = rcpt_sub.add_parser("record", parents=[common], help="Record a standardized worker_done receipt.")
    p_rcpt_record.add_argument("--dispatch", dest="dispatch_id", required=True, help="Dispatch ID.")
    p_rcpt_record.add_argument("--outcome", choices=RECEIPT_OUTCOMES, required=True, help="Dispatch outcome.")
    p_rcpt_record.add_argument("--summary", required=True, help="Short summary of work done.")
    p_rcpt_record.add_argument(
        "--files-changed",
        action="append",
        default=[],
        help="Created/modified files (repeatable or comma-separated).",
    )
    p_rcpt_record.add_argument("--remaining", default="", help="Remaining work or follow-ups.")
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

    p_rcpt_verify = rcpt_sub.add_parser("verify", parents=[common], help="Record coordinator verification on a receipt.")
    p_rcpt_verify.add_argument("dispatch_id", help="Dispatch ID.")
    p_rcpt_verify.add_argument(
        "--status",
        choices=VERIFICATION_STATUSES,
        default="verified",
        help="Verification status (default: verified).",
    )
    p_rcpt_verify.add_argument("--notes", default="", help="Verification notes.")

    return parser


def _handle_command(args: argparse.Namespace, store: MaoStore, wm: WorkerManager, as_json: bool) -> int:
    group = args.group
    action = getattr(args, "action", None)

    if group == "run":
        if action == "create":
            run = store.create_run(name=args.name, objective=args.objective, run_id=args.run_id)
            _print_output(run, as_json=as_json, human_text=f"Created run {run['run_id']} ({run['name']})")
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
            stopped_workers: list[dict[str, Any]] = []
            if args.stop_workers:
                for w in store.list_workers(run_id=args.run_id):
                    if w["status"] in ("starting", "running", "stalled"):
                        stopped_workers.append(wm.stop_worker(w["worker_id"], reason="Run stopped"))
            run = store.stop_run(args.run_id)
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
            task = store.create_task(
                run_id=args.run_id,
                slug=args.slug,
                brief_path=args.brief,
                title=args.title,
                task_dir=args.task_dir,
                result_file=args.result_file,
                depends_on=deps,
                task_id=args.task_id,
            )
            _print_output(
                task,
                as_json=as_json,
                human_text=f"Created task {task['task_id']} [{task['status']}] (deps={task['depends_on']})",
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
            text = (
                f"Task {task['task_id']} [{task['status']}] ({task['verification_status']})\n"
                f"Run: {task['run_id']} | Slug: {task['slug']} | Title: {task['title']}\n"
                f"Brief: {task['brief_path']}\n"
                f"Task Dir: {task['task_dir']} | Result File: {task['result_file'] or '-'}\n"
                f"Depends On: {task['depends_on']} | Dependents: {task['dependents']}\n"
                f"Open Gates: {task['open_gate_ids']} | Current Dispatch: {task['current_dispatch_id'] or '-'}"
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
        if action == "verify":
            task = store.verify_task(args.task_id, status=args.status, notes=args.notes)
            _print_output(
                task,
                as_json=as_json,
                human_text=f"Task {task['task_id']} verification set to {task['verification_status']}",
            )
            return 0

    if group == "dispatch":
        if action == "create":
            disp = store.create_dispatch(
                task_id=args.task_id,
                retry_of=args.retry_of,
                change_summary=args.changes,
                dispatch_id=args.dispatch_id,
            )
            _print_output(
                disp,
                as_json=as_json,
                human_text=f"Created dispatch {disp['dispatch_id']} (attempt {disp['attempt']}, retry_of={disp['retry_of'] or '-'})",
            )
            return 0
        if action == "list":
            dispatches = store.list_dispatches(run_id=args.run_id, task_id=args.task_id)
            table = _format_table(
                ["DISPATCH_ID", "TASK_ID", "ATTEMPT", "STATUS", "RETRY_OF"],
                [
                    [
                        d["dispatch_id"],
                        d["task_id"],
                        str(d["attempt"]),
                        d["status"],
                        d["retry_of"] or "-",
                    ]
                    for d in dispatches
                ],
            )
            _print_output({"dispatches": dispatches}, as_json=as_json, human_text=table)
            return 0
        if action == "show":
            disp = store.get_dispatch(args.dispatch_id)
            text = (
                f"Dispatch {disp['dispatch_id']} [{disp['status']}] (attempt {disp['attempt']})\n"
                f"Task: {disp['task_id']} | Run: {disp['run_id']}\n"
                f"Retry Chain: {' -> '.join(disp['retry_chain'])}\n"
                f"Changes: {disp['change_summary'] or '-'}\n"
                f"Task Dir: {disp['task_dir']}\n"
                f"Receipt: {disp['receipt']['outcome'] if disp['receipt'] else 'NONE (unverified)'}"
            )
            _print_output(disp, as_json=as_json, human_text=text)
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
            res = wm.start_worker(
                task_id=args.task_id,
                adapter=args.agent,
                host=args.host,
                workdir=args.workdir,
                model=args.model,
                effort=args.effort,
                permission_mode=args.permission_mode,
                allowed_tools=allowed,
                disallowed_tools=disallowed,
                allow_interactive_tools=args.allow_interactive_tools,
                dangerously_skip_permissions=args.dangerously_skip_permissions,
                timeout_sec=args.timeout_sec,
                stall_timeout_sec=args.stall_timeout_sec,
                log_file=args.log_file,
                result_file=args.result_file,
                retry_of=args.retry_of,
                change_summary=args.changes,
                dispatch_id=args.dispatch_id,
                binary=args.binary,
                command_template=cmd_tokens if cmd_tokens else None,
                env_path=args.env_path,
                prompt_prefix=args.prompt_prefix,
                wait=args.wait,
                dry_run=args.dry_run,
            )
            if args.dry_run:
                spec = res["launch_spec"]
                _print_output(
                    res,
                    as_json=as_json,
                    human_text=f"Dry-run [{spec['adapter']}@{spec['host']}]: {' '.join(spec['exec_command'])}",
                )
            else:
                w = res["worker"]
                d = res["dispatch"]
                _print_output(
                    res,
                    as_json=as_json,
                    human_text=(
                        f"Started worker {w['worker_id']} [{w['status']}] "
                        f"(dispatch={d['dispatch_id']}, adapter={w['adapter']}, host={w['host']}, pid={w['pid']})"
                    ),
                )
            return 0
        if action == "list":
            wm.refresh_active_workers(run_id=args.run_id)
            workers = store.list_workers(run_id=args.run_id, status=args.status)
            table = _format_table(
                ["WORKER_ID", "DISPATCH_ID", "ADAPTER", "HOST", "STATUS", "PID"],
                [
                    [
                        w["worker_id"],
                        w["dispatch_id"],
                        w["adapter"],
                        w["host"],
                        w["status"],
                        str(w["pid"] if w["pid"] is not None else "-"),
                    ]
                    for w in workers
                ],
            )
            _print_output({"workers": workers}, as_json=as_json, human_text=table)
            return 0
        if action == "status":
            st = wm.refresh_worker(args.target)
            w = st["worker"]
            text = (
                f"Worker {w['worker_id']} [{w['status']}] (dispatch={w['dispatch_id']})\n"
                f"Adapter: {w['adapter']} | Host: {w['host']} | PID: {w['pid']} (alive={st['pid_alive']})\n"
                f"Stalled: {st['stalled']} | Last Heartbeat: {w['last_heartbeat_at'] or '-'}\n"
                f"Log: {w['log_file']} ({st['log_size']} bytes) | Receipt: {st['has_receipt']}"
            )
            _print_output(st, as_json=as_json, human_text=text)
            return 0
        if action == "read":
            data = wm.read_worker(args.target, tail=args.tail)
            header = (
                f"Worker {data['worker']['worker_id']} [{data['worker']['status']}] "
                f"— log: {data['log_file']} ({data['log_lines']} lines)"
            )
            body = data["log_tail"] or "(log empty)"
            _print_output(data, as_json=as_json, human_text=f"{header}\n---\n{body}")
            return 0
        if action == "stop":
            w = wm.stop_worker(args.target, reason=args.reason)
            _print_output(w, as_json=as_json, human_text=f"Stopped worker {w['worker_id']} [{w['status']}]")
            return 0
        if action == "release":
            w = wm.release_worker(args.target)
            _print_output(w, as_json=as_json, human_text=f"Released worker {w['worker_id']} at {w['released_at']}")
            return 0

    if group == "msg":
        if action == "send":
            payload_obj: dict[str, Any] = {}
            if args.payload:
                try:
                    parsed = json.loads(args.payload)
                except json.JSONDecodeError as exc:
                    raise ValidationError(f"Invalid JSON in --payload: {exc}") from exc
                if not isinstance(parsed, dict):
                    raise ValidationError("--payload must be a JSON object")
                payload_obj = parsed
            msg = store.send_message(
                run_id=args.run_id,
                kind=args.kind,
                recipient=args.recipient,
                sender=args.sender,
                task_id=args.task_id,
                dispatch_id=args.dispatch_id,
                subject=args.subject,
                body=args.body,
                payload=payload_obj,
            )
            _print_output(
                msg,
                as_json=as_json,
                human_text=f"Sent {msg['kind']} message {msg['message_id']} -> {msg['recipient']}",
            )
            return 0
        if action == "list":
            kinds = _parse_csv_list(args.kind) if args.kind else None
            msgs = store.list_messages(
                run_id=args.run_id,
                recipient=args.recipient,
                kinds=kinds,
                unacked_only=args.unacked_only,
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

    if group == "check":
        ack_ids = _parse_csv_list(args.ack)
        types = _parse_csv_list(args.types) if args.types else None
        deadline = time.monotonic() + max(0.0, args.timeout)
        acked_first: list[dict[str, Any]] = []
        first_iter = True
        timed_out = False
        while True:
            wm.refresh_active_workers(run_id=args.run_id)
            res = store.check_inbox(
                run_id=args.run_id,
                recipient=args.recipient,
                types=types,
                ack_ids=ack_ids if first_iter else None,
                include_heartbeats=args.include_heartbeats,
                auto_ack=args.auto_ack,
            )
            if first_iter:
                acked_first = res["acked"]
                first_iter = False
            messages = res["messages"]
            if messages or not args.wait:
                break
            if time.monotonic() >= deadline:
                timed_out = True
                break
            time.sleep(min(max(0.05, args.poll_interval), max(0.0, deadline - time.monotonic())))
        out = {"acked": acked_first, "messages": messages, "timed_out": timed_out}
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
            gate = store.create_gate(
                task_id=args.task_id,
                question=args.question,
                options=opts,
                category=args.category,
                gate_id=args.gate_id,
            )
            _print_output(
                gate,
                as_json=as_json,
                human_text=f"Created gate {gate['gate_id']} blocking task {gate['task_id']} ({gate['category']})",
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
            files = _parse_csv_list(args.files_changed)
            res = store.record_receipt(
                dispatch_id=args.dispatch_id,
                outcome=args.outcome,
                summary=args.summary,
                files_changed=files,
                remaining_work=args.remaining,
            )
            if args.write_file:
                _write_receipt_file(Path(args.write_file), res["receipt"])
                res["receipt_file"] = str(Path(args.write_file))
            rcpt = res["receipt"]
            unblocked = res["unblocked_tasks"]
            _print_output(
                res,
                as_json=as_json,
                human_text=(
                    f"Recorded receipt {rcpt['receipt_id']} [{rcpt['outcome']}] "
                    f"(unblocked tasks: {unblocked or 'none'})"
                ),
            )
            return 0
        if action == "ingest":
            p = Path(args.file_path)
            if not p.is_file():
                raise ValidationError(f"Receipt file not found: {p}")
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                raise ValidationError(f"Invalid JSON in receipt file {p}: {exc}") from exc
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
            outcome = raw.get("outcome")
            summary = raw.get("summary")
            if not outcome or not summary:
                raise ValidationError("Receipt JSON must include 'outcome' and 'summary'")
            files = raw.get("files_changed") or []
            if not isinstance(files, list):
                raise ValidationError("'files_changed' in receipt JSON must be a list")
            remaining = str(raw.get("remaining_work") or "")
            res = store.record_receipt(
                dispatch_id=args.dispatch_id,
                outcome=str(outcome),
                summary=str(summary),
                files_changed=[str(x) for x in files],
                remaining_work=remaining,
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
        if action == "verify":
            rcpt = store.verify_receipt(args.dispatch_id, status=args.status, notes=args.notes)
            _print_output(
                rcpt,
                as_json=as_json,
                human_text=f"Receipt {rcpt['receipt_id']} verification set to {rcpt['verification_status']}",
            )
            return 0

    raise ValidationError("No command provided. Run 'mao --help' for usage.")


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    as_json = bool(getattr(args, "json", False))

    if args.version:
        _print_output({"version": __version__}, as_json=as_json, human_text=f"mao {__version__}")
        return 0

    if not args.group:
        if as_json:
            print(json.dumps({"error": {"code": "usage_error", "message": "No command specified"}}), file=sys.stderr)
            return 2
        parser.print_help()
        return 0

    try:
        state_dir = _resolve_state_dir(getattr(args, "state_dir", None))
        store = MaoStore(state_dir)
        wm = WorkerManager(store)
        return _handle_command(args, store, wm, as_json=as_json)
    except MaoError as exc:
        if as_json:
            err_obj = {
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                    "details": exc.details,
                }
            }
            print(json.dumps(err_obj, indent=2), file=sys.stderr)
        else:
            print(f"error [{exc.code}]: {exc.message}", file=sys.stderr)
        return exc.exit_code
    except KeyboardInterrupt:
        if as_json:
            print(json.dumps({"error": {"code": "interrupted", "message": "Interrupted"}}), file=sys.stderr)
        else:
            print("Interrupted.", file=sys.stderr)
        return 130
