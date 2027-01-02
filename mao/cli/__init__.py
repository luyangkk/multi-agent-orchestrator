"""Command-line interface package for multi-agent-orchestrator (mao)."""

from __future__ import annotations

import argparse
import importlib
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any, Sequence

from mao import __version__
from mao.cli.common import (
    CLI_GROUPS,
    GROUP_MODULES,
    _CliUsageError,
    _MaoArgumentParser,
    _argv_has_flag,
    _detect_cli_group,
    _emit_error,
    _print_output,
    _read_text_or_file,
    _resolve_state_dir,
    _routing_file,
    open_cli_store,
)
from mao.errors import MaoError, ValidationError
from mao.models import CAPABILITIES

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "MaoStore": ("mao.db", "MaoStore"),
    "open_store": ("mao.db", "open_store"),
    "WorkerManager": ("mao.worker", "WorkerManager"),
    "finish_dispatch": ("mao.cli.execution", "finish_dispatch"),
    "_write_receipt_file": ("mao.cli.execution", "_write_receipt_file"),
    "_dispatch_quick": ("mao.cli.execution", "_dispatch_quick"),
    "_dispatch_accept": ("mao.cli.execution", "_dispatch_accept"),
}


def __getattr__(name: str) -> Any:
    spec = _LAZY_EXPORTS.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = spec
    value = getattr(importlib.import_module(mod_name), attr_name)
    globals()[name] = value
    return value


def _get_worker_manager_cls() -> Any:
    if "WorkerManager" in globals():
        return globals()["WorkerManager"]
    from mao.worker import WorkerManager
    return WorkerManager


def _build_parser(*, only_group: str | None = None) -> argparse.ArgumentParser:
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

    if only_group is None:
        from mao.orchestration import cli as workflow_cli
        from mao.cli import capability, core, execution, isolation, learning, messaging, outcomes, routing

        capability.add_parsers(sub, common)
        learning.add_parsers(sub, common)
        workflow_cli.add_parsers(sub, common)
        routing.add_parsers(sub, common, idempotent, only_group=None)
        isolation.add_parsers(sub, common, idempotent, only_group=None)
        task_sub = core.add_parsers(sub, common, idempotent, only_group=None)
        outcomes._add_outcome_parsers(sub, task_sub, common, idempotent, only_group=None)
        execution.add_parsers(sub, common, idempotent, only_group=None)
        messaging.add_parsers(sub, common, idempotent, only_group=None)
        return parser

    mod_name = GROUP_MODULES.get(only_group)
    if mod_name is None:
        return parser
    mod = importlib.import_module(mod_name)
    if only_group in ("workflow", "capability", "learning"):
        mod.add_parsers(sub, common)
    elif only_group == "task":
        from mao.cli import outcomes

        task_sub = mod.add_parsers(sub, common, idempotent, only_group="task")
        outcomes._add_outcome_parsers(sub, task_sub, common, idempotent, only_group="task")
    elif only_group in ("workspace", "outcome", "effect"):
        mod._add_outcome_parsers(sub, None, common, idempotent, only_group=only_group)
    else:
        mod.add_parsers(sub, common, idempotent, only_group=only_group)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    pre_json = _argv_has_flag(raw_argv, "--json")
    pre_debug = _argv_has_flag(raw_argv, "--debug")

    # Fast path for `mao --version` without importing any domain module or building subparsers.
    if (
        "--version" in raw_argv
        and "-h" not in raw_argv
        and "--help" not in raw_argv
        and _detect_cli_group(raw_argv) is None
        and all(t in ("--version", "--json", "--debug") for t in raw_argv)
    ):
        _print_output(
            {"name": "mao", "version": __version__, "capabilities": CAPABILITIES},
            as_json=pre_json, human_text=f"mao {__version__}",
        )
        return 0

    only_group = _detect_cli_group(raw_argv)
    parser = _build_parser(only_group=only_group)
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
            from mao import outcome, ssh_dispatch

            raw = sys.stdin.buffer.read(ssh_dispatch.MAX_REQUEST + 1)
            if len(raw) > ssh_dispatch.MAX_REQUEST:
                raise ValidationError("Managed SSH request exceeds its size limit")
            try:
                request = outcome.parse_json(raw.decode("utf-8"))
            except UnicodeError as exc:
                raise ValidationError("Managed SSH requests require UTF-8 JSON") from exc
            _print_output(ssh_dispatch.handle_ssh_request(args.remote_root, request), as_json=True)
            return 0
        if args.group == "capability":
            from mao.cli import capability

            result = capability.handle(args, _resolve_state_dir(getattr(args, "state_dir", None)))
            _print_output(result, as_json=as_json)
            return 0
        if args.group == "workflow":
            from mao.orchestration import cli as workflow_cli

            result = workflow_cli.handle(args, _routing_file, _resolve_state_dir(getattr(args, "state_dir", None)))
            replay = getattr(args, "replay_fallback", None)
            _print_output(result, as_json=as_json,
                          human_text=workflow_cli.fallback_summary(result) if replay and not as_json else None)
            return 0
        if args.group == "plan":
            from mao.selector import plan

            result = plan(_routing_file(args.requirement), args.strategy_version, _routing_file(args.snapshot))
            print(json.dumps(result, sort_keys=True, allow_nan=False, indent=2))
            return 0
        if args.group == "probe" and getattr(args, "action", None) == "suite":
            from mao.cli import routing

            return routing._handle_probe_suite(args, as_json=as_json)
        if args.group == "probe" and args.action == "spec":
            from mao.probes import render_probe_spec

            spec = render_probe_spec(
                workspace_id=args.workspace_id, unit_id=args.unit_id, effort=args.effort,
                case_id=args.case_id, probe_run_id=args.probe_run_id, suite_version=args.suite_version,
                suite_file=args.suite_file, expected_sha256=args.expected_sha256,
            )
            print(json.dumps(spec, sort_keys=True, indent=2))
            return 0
        if args.group == "task" and args.action == "profile":
            from mao import task_profiles

            if args.profile_action == "list":
                result = {"profiles": task_profiles.list_profiles()}
            else:
                result = task_profiles.render_profile(args.profile, args.workspace_id)
            print(json.dumps(result, sort_keys=True, indent=2))
            return 0
        if args.group == "outcome" and args.action == "providers":
            from mao import outcome_providers

            _print_output(outcome_providers.describe(), as_json=as_json)
            return 0

        state_dir = _resolve_state_dir(getattr(args, "state_dir", None))
        if args.group == "learning":
            from mao.cli import learning

            return learning.handle(args, state_dir, as_json=as_json)
        if args.group == "shadow" and args.action == "workflow":
            from contextlib import closing
            from mao.cli.routing import workflow_shadow_summary
            from mao.db import MaoStore
            from mao.orchestration.shadow import report

            with closing(MaoStore.open_readonly(state_dir)) as store:
                result = report(store, window_days=args.window_days, run_id=args.run, role=args.role,
                                task_family=args.task_family, details=args.details)
            _print_output(result, as_json=as_json or args.details,
                          human_text=None if as_json or args.details else workflow_shadow_summary(result))
            return 0
        if args.group == "dispatch" and args.action == "finish":
            from mao.cli import execution

            result = execution.finish_dispatch(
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
            from mao.cli import routing
            from mao.db import MaoStore

            ro_store = MaoStore.open_readonly(state_dir)
            return routing._handle_probe(args, ro_store, as_json=as_json)
        if args.group == "registry":
            from mao.cli import routing

            _print_output(routing._registry_command(args, state_dir), as_json=as_json)
            return 0
        if args.group == "preflight":
            from mao.cli import routing

            return routing._handle_preflight(args, state_dir, as_json=as_json)
        if args.group == "db":
            from mao.cli import core

            return core._handle_db_command(args, state_dir, as_json=as_json)

        store = open_cli_store(state_dir)
        group = args.group
        mod_name = GROUP_MODULES[group]
        mod = importlib.import_module(mod_name)
        if group in ("workspace", "outcome", "effect") or (group == "task" and getattr(args, "action", None) == "spec"):
            from mao.cli import outcomes

            return outcomes.handle(args, store, as_json=as_json)
        if group in ("run", "task", "gate", "request", "dispatch", "worker", "receipt", "msg", "check"):
            wm = _get_worker_manager_cls()(store)
            return mod.handle(args, store, wm, as_json=as_json)
        return mod.handle(args, store, as_json=as_json)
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
        _emit_error(
            as_json=as_json,
            code="io_error",
            message=str(exc) or exc.__class__.__name__,
            details={"exception": exc.__class__.__name__, "errno": exc.errno},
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
