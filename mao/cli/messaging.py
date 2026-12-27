"""Inbox messaging, Q&A, and check/wait CLI commands."""

from __future__ import annotations

import argparse
import json
import os
import time
from typing import Any

from mao.cli.common import (
    _format_table, _parse_csv_list, _parse_options_arg, _print_output, _read_text_or_file,
    _resolve_env_arg, _validate_wait_params,
)
from mao.db import MaoStore
from mao.errors import ValidationError
from mao.models import DEFAULT_COORDINATOR_RECIPIENT, MESSAGE_KINDS, QUESTION_STATUSES


def add_parsers(
    sub: Any, common: argparse.ArgumentParser, idempotent: argparse.ArgumentParser,
    *, only_group: str | None = None,
) -> None:
    if only_group is None or only_group == 'msg':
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
    if only_group is None or only_group == 'check':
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


def handle(args: argparse.Namespace, store: MaoStore, wm: Any, *, as_json: bool) -> int:
    group = args.group
    action = getattr(args, "action", None)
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


    raise ValidationError(f"Unknown messaging command: {group}")
