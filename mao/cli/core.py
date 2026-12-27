"""Core run, task, gate, request, and database maintenance CLI commands."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from mao.cli.common import (
    _format_table, _parse_csv_list, _parse_options_arg, _print_output, _read_text_or_file,
    _resolve_env_arg,
)
from mao.cli.outcomes import _add_outcome_parsers
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.models import (
    DEFAULT_COORDINATOR_RECIPIENT, GATE_CATEGORIES, GATE_STATUSES, RUN_STATUSES, TASK_STATUSES,
    normalize_task_path,
)


def add_parsers(
    sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
    *, only_group: str | None = None,
) -> Any:
    task_sub = None
    if only_group is None or only_group == 'run':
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
    task_sub = None
    if only_group is None or only_group == 'task':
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

    if only_group is None or only_group == 'gate':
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
    if only_group is None or only_group == 'request':
        p_req = sub.add_parser("request", parents=[common], help="Inspect stored idempotent mutation receipts.")
        req_sub = p_req.add_subparsers(dest="action", required=True)

        p_req_show = req_sub.add_parser("show", parents=[common], help="Show a stored mutation receipt by request ID.")
        p_req_show.add_argument("request_id", help="Mutation request ID.")

        p_req_list = req_sub.add_parser("list", parents=[common], help="List recent mutation receipts.")
        p_req_list.add_argument("--limit", type=int, default=50, help="Maximum receipts to list (default: 50).")

    # ---- db ----
    if only_group is None or only_group == 'db':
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


    return task_sub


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


def handle(args: argparse.Namespace, store: MaoStore, wm: Any, *, as_json: bool) -> int:
    group = args.group
    action = getattr(args, "action", None)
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


    raise ValidationError(f"Unknown core command: {group}")
