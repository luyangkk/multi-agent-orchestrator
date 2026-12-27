"""Worktree and acceptance contract CLI commands."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from mao.cli.common import _format_table, _print_output
from mao.contracts import (
    create_contract, list_contracts, recheck_contract, show_contract, verify_contract,
)
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.models import open_regular_nofollow, read_bounded_utf8_fd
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


def add_parsers(
    sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
    *, only_group: str | None = None,
) -> None:
    if only_group is None or only_group == 'worktree':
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

    if only_group is None or only_group == 'contract':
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


def handle(args: argparse.Namespace, store: MaoStore, *, as_json: bool) -> int:
    if args.group == "worktree":
        return _handle_worktree(args, store, as_json)
    return _handle_contract(args, store, as_json)
