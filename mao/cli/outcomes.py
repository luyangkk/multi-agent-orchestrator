"""Outcome, TaskSpec, profile, workspace, and effect CLI commands."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import Any

from mao import outcome, outcome_providers, ssh_dispatch, task_profiles
from mao.cli.common import _print_output, _read_text_or_file
from mao.db import MaoStore
from mao.effects import EffectService
from mao.errors import ValidationError


def _add_outcome_parsers(
    sub: Any, task_sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
    *, only_group: str | None = None,
) -> None:
    def commands(parent: Any, group: str, help_text: str, dest: str) -> Any:
        parser = parent.add_parser(group, parents=[common], help=help_text)
        return parser.add_subparsers(dest=dest, required=True)

    def json_input(parser: argparse.ArgumentParser, *, required: bool = True) -> None:
        inputs = parser.add_mutually_exclusive_group(required=required)
        inputs.add_argument("--file", help="Read JSON from a file.")
        inputs.add_argument("--value", help="Read inline JSON.")

    if task_sub is not None:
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

    if only_group is None or only_group == "workspace":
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

    if only_group is None or only_group == "outcome":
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

    if only_group is None or only_group == "effect":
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


def handle(args: argparse.Namespace, store: MaoStore, *, as_json: bool) -> int:
    _print_output(_outcome_command(args, store), as_json=as_json)
    return 0
