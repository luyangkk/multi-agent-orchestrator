"""Inbox messages, Q&A threads, decision gates, and mutation idempotency receipts."""

from __future__ import annotations

from collections import deque
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import heapq
import json
import os
from pathlib import Path, PurePosixPath
import re
import secrets
import shlex
import shutil
import sqlite3
import stat
import sys
from tempfile import TemporaryDirectory
import threading
import time
from typing import Any, Callable, Iterator
import weakref

from mao import effects, outcome, outcome_git, outcome_providers, task_profiles
from mao.adapters import (
    LaunchSpec, assert_distinct_launch_paths, describe_adapter, launch_paths, validate_launch_requirements,
)
from mao.errors import (
    BlockedError,
    ConflictError,
    CycleError,
    MaoError,
    NotFoundError,
    ValidationError,
)
from mao.failures import classify_failure
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    ADAPTER_NAMES,
    DEFAULT_CIRCUIT_BREAK_FAILURES,
    DEFAULT_COORDINATOR_RECIPIENT,
    DEFAULT_STALL_TIMEOUT_SEC,
    DEFAULT_TIMEOUT_SEC,
    DISPATCH_STATUSES,
    FAILURE_CLASSES,
    GATE_CATEGORIES,
    GATE_STATUSES,
    MAX_RECEIPT_FILE_BYTES,
    MESSAGE_KINDS,
    QUESTION_STATUSES,
    RECEIPT_OUTCOMES,
    RUN_STATUSES,
    SCHEMA_VERSION,
    TASK_STATUSES,
    TERMINAL_DISPATCH_STATUSES,
    TERMINAL_WORKER_STATUSES,
    WORKER_STATUSES,
    canonicalize_local_path,
    compute_worker_liveness,
    dispatch_timestamp,
    ensure_private_dir,
    get_process_start_token,
    harden_private_dir,
    inspect_worker_process,
    is_pid_alive,
    normalize_system_alias,
    normalize_task_path,
    open_regular_nofollow,
    read_bounded_utf8_fd,
    utc_now_iso,
    utc_today_str,
    validate_pool_policy,
    validate_safe_id,
    wave_block,
)
from mao.outcome import digest as _outcome_digest
from mao.outcome_files import CollectionError, read_structured, relative_paths

from mao.store.schema import (
    _ACTIVE_WORKER_STATUSES,
    _ALLOWED_WORKER_UPDATE_FIELDS,
    _DISPATCH_BINDING_COLUMNS,
    _LEGAL_DISPATCH_TRANSITIONS,
    _LEGAL_WORKER_TRANSITIONS,
    _SQLITE_IN_CHUNK,
    _deserialize_gate,
    _deserialize_message,
    _deserialize_mutation_receipt,
    _deserialize_question,
    _deserialize_receipt,
    _deserialize_run,
    _deserialize_worker,
    _format_breaker_error,
    _is_dispatch_circuit_broken,
    _require_non_empty_str,
    _require_positive_int,
    _slugify,
    _validate_dict,
    _validate_enum,
    _validate_str_list,
)


class MessagingMixin:
    """Messages, questions, gates, and idempotency-receipt persistence."""

    def _send_message_conn(
        self,
        conn: sqlite3.Connection,
        run_id: str,
        kind: str,
        *,
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        sender: str = DEFAULT_COORDINATOR_RECIPIENT,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        subject: str = "",
        body: str = "",
        payload: dict[str, Any] | None = None,
        thread_id: str | None = None,
        reply_to: str | None = None,
    ) -> dict[str, Any]:
        self._get_run_row(conn, run_id)
        _validate_enum(kind, MESSAGE_KINDS, "message kind")
        recipient_clean = _require_non_empty_str(recipient, "recipient")
        sender_clean = _require_non_empty_str(sender, "sender")
        payload_dict = _validate_dict(payload, "payload")

        if task_id is not None:
            task_row = self._get_task_row(conn, task_id)
            if task_row["run_id"] != run_id:
                raise ValidationError(
                    f"Task {task_id!r} belongs to run {task_row['run_id']!r}, not {run_id!r}"
                )
        if dispatch_id is not None:
            dispatch_row = self._get_dispatch_row(conn, dispatch_id)
            if dispatch_row["run_id"] != run_id:
                raise ValidationError(
                    f"Dispatch {dispatch_id!r} belongs to run {dispatch_row['run_id']!r}, "
                    f"not {run_id!r}"
                )
            if task_id is not None and dispatch_row["task_id"] != task_id:
                raise ValidationError(
                    f"Dispatch {dispatch_id!r} belongs to task {dispatch_row['task_id']!r}, "
                    f"not {task_id!r}"
                )

        now = utc_now_iso()
        temp_id = f"tmp-{secrets.token_hex(8)}"
        cur = conn.execute(
            "INSERT INTO messages "
            "(message_id, run_id, task_id, dispatch_id, recipient, sender, kind, "
            "subject, body, payload_json, thread_id, reply_to, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                temp_id,
                run_id,
                task_id,
                dispatch_id,
                recipient_clean,
                sender_clean,
                kind,
                str(subject),
                str(body),
                json.dumps(payload_dict, sort_keys=True),
                thread_id,
                reply_to,
                now,
            ),
        )
        seq = cur.lastrowid
        message_id = f"msg-{seq:06d}"
        conn.execute(
            "UPDATE messages SET message_id = ? WHERE seq = ?",
            (message_id, seq),
        )

        # Late heartbeats for already-settled workers must not mutate liveness timestamps.
        if kind == "heartbeat" and dispatch_id is not None:
            cur_w = conn.execute(
                "UPDATE workers SET last_heartbeat_at = ?, stalled_alerted = 0, "
                "status = CASE WHEN status = 'stalled' THEN 'running' ELSE status END "
                "WHERE dispatch_id = ? AND status IN ('running', 'stalled')",
                (now, dispatch_id),
            )
            cur_d = conn.execute(
                "UPDATE dispatches SET status = 'running' "
                "WHERE dispatch_id = ? AND status = 'stalled'",
                (dispatch_id,),
            )
            if cur_w.rowcount > 0 or cur_d.rowcount > 0:
                conn.execute(
                    "UPDATE tasks SET status = 'running', updated_at = ? "
                    "WHERE current_dispatch_id = ? AND status IN ('dispatched', 'ready') "
                    "AND EXISTS ("
                    "  SELECT 1 FROM dispatches d "
                    "  WHERE d.dispatch_id = tasks.current_dispatch_id AND d.status = 'running'"
                    ")",
                    (now, dispatch_id),
                )

        msg_row = conn.execute("SELECT * FROM messages WHERE seq = ?", (seq,)).fetchone()
        assert msg_row is not None
        return _deserialize_message(msg_row)


    def _ack_messages_conn(
        self,
        conn: sqlite3.Connection,
        message_ids: list[str],
        acked_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        *,
        run_id: str | None = None,
        recipient: str | None = None,
    ) -> list[dict[str, Any]]:
        acked_by_clean = _require_non_empty_str(acked_by, "acked_by")
        scoped_run = _require_non_empty_str(run_id, "run_id") if run_id is not None else None
        scoped_recipient = (
            _require_non_empty_str(recipient, "recipient") if recipient is not None else None
        )
        ids = _validate_str_list(message_ids, "message_ids")
        if not ids:
            return []

        deduped = list(dict.fromkeys(ids))
        placeholders = ",".join("?" for _ in deduped)
        existing_rows = conn.execute(
            f"SELECT message_id, run_id, recipient FROM messages WHERE message_id IN ({placeholders})",
            tuple(deduped),
        ).fetchall()
        row_by_id = {r["message_id"]: r for r in existing_rows}
        missing = [mid for mid in deduped if mid not in row_by_id]
        if missing:
            raise NotFoundError(
                f"Message(s) not found: {', '.join(missing)}",
                details={"missing_message_ids": missing},
            )

        out_of_scope_run = [
            mid for mid in deduped if scoped_run is not None and row_by_id[mid]["run_id"] != scoped_run
        ]
        out_of_scope_recipient = [
            mid
            for mid in deduped
            if scoped_recipient is not None and row_by_id[mid]["recipient"] != scoped_recipient
        ]
        out_of_scope_set = set(out_of_scope_run) | set(out_of_scope_recipient)
        out_of_scope = [mid for mid in deduped if mid in out_of_scope_set]
        if out_of_scope:
            reasons: list[str] = []
            if out_of_scope_run:
                reasons.append(f"run_id != {scoped_run!r}")
            if out_of_scope_recipient:
                reasons.append(f"recipient != {scoped_recipient!r}")
            raise ValidationError(
                f"Message(s) outside ack scope ({', '.join(reasons)}): {', '.join(out_of_scope)}",
                details={
                    "out_of_scope_message_ids": out_of_scope,
                    "run_id": scoped_run,
                    "recipient": scoped_recipient,
                },
            )

        now = utc_now_iso()
        update_clauses = [f"message_id IN ({placeholders})", "acked_at IS NULL"]
        update_params: list[Any] = [now, acked_by_clean, *deduped]
        if scoped_run is not None:
            update_clauses.append("run_id = ?")
            update_params.append(scoped_run)
        if scoped_recipient is not None:
            update_clauses.append("recipient = ?")
            update_params.append(scoped_recipient)
        conn.execute(
            f"UPDATE messages SET acked_at = ?, acked_by = ? "
            f"WHERE {' AND '.join(update_clauses)}",
            tuple(update_params),
        )

        rows = conn.execute(
            f"SELECT * FROM messages WHERE message_id IN ({placeholders})",
            tuple(deduped),
        ).fetchall()
        by_id = {r["message_id"]: _deserialize_message(r) for r in rows}
        return [by_id[mid] for mid in deduped]


    def send_message(
        self,
        run_id: str,
        kind: str,
        *,
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        sender: str = DEFAULT_COORDINATOR_RECIPIENT,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        subject: str = "",
        body: str = "",
        payload: dict[str, Any] | None = None,
        thread_id: str | None = None,
        reply_to: str | None = None,
    ) -> dict[str, Any]:
        with self._connect(write=True) as conn:
            return self._send_message_conn(
                conn,
                run_id,
                kind,
                recipient=recipient,
                sender=sender,
                task_id=task_id,
                dispatch_id=dispatch_id,
                subject=subject,
                body=body,
                payload=payload,
                thread_id=thread_id,
                reply_to=reply_to,
            )


    def list_messages(
        self,
        run_id: str | None = None,
        recipient: str | None = None,
        kinds: list[str] | None = None,
        unacked_only: bool = False,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0):
            raise ValidationError("limit must be a positive integer", details={"limit": limit})
        validated_kinds: list[str] | None = None
        if kinds is not None:
            validated_kinds = [
                _validate_enum(k, MESSAGE_KINDS, "message kind")
                for k in _validate_str_list(kinds, "kinds")
            ]
            if not validated_kinds:
                return []

        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if recipient is not None:
            clauses.append("recipient = ?")
            params.append(recipient)
        if validated_kinds is not None:
            placeholders = ",".join("?" for _ in validated_kinds)
            clauses.append(f"kind IN ({placeholders})")
            params.extend(validated_kinds)
        if unacked_only:
            clauses.append("acked_at IS NULL")

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        limit_sql = ""
        if limit is not None:
            limit_sql = " LIMIT ?"
            params.append(limit)
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM messages {where} ORDER BY seq ASC{limit_sql}",
                tuple(params),
            ).fetchall()
            return [_deserialize_message(r) for r in rows]


    def ack_messages(
        self,
        message_ids: list[str],
        acked_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        *,
        run_id: str | None = None,
        recipient: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._connect(write=True) as conn:
            return self._ack_messages_conn(
                conn,
                message_ids,
                acked_by=acked_by,
                run_id=run_id,
                recipient=recipient,
            )


    def check_inbox(
        self,
        run_id: str | None = None,
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        types: list[str] | None = None,
        ack_ids: list[str] | None = None,
        include_heartbeats: bool = False,
        auto_ack: bool = False,
        limit: int | None = None,
    ) -> dict[str, Any]:
        recipient_clean = _require_non_empty_str(recipient, "recipient")
        if limit is not None and (not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0):
            raise ValidationError("limit must be a positive integer", details={"limit": limit})
        validated_types: list[str] | None = None
        if types is not None:
            validated_types = [
                _validate_enum(t, MESSAGE_KINDS, "message kind")
                for t in _validate_str_list(types, "types")
            ]

        needs_write = bool(ack_ids) or bool(auto_ack)
        with self._connect(write=needs_write) as conn:
            acked_list: list[dict[str, Any]] = []
            if ack_ids:
                acked_list = self._ack_messages_conn(
                    conn,
                    ack_ids,
                    acked_by=recipient_clean,
                    run_id=run_id,
                    recipient=recipient_clean,
                )

            if validated_types is not None and not validated_types:
                return {"acked": acked_list, "messages": [], "has_more": False}

            clauses = ["recipient = ?", "acked_at IS NULL"]
            params: list[Any] = [recipient_clean]
            if run_id is not None:
                clauses.append("run_id = ?")
                params.append(run_id)
            if validated_types is not None:
                placeholders = ",".join("?" for _ in validated_types)
                clauses.append(f"kind IN ({placeholders})")
                params.extend(validated_types)
            elif not include_heartbeats:
                clauses.append("kind != 'heartbeat'")

            where = " AND ".join(clauses)
            if limit is not None:
                rows = conn.execute(
                    f"SELECT * FROM messages WHERE {where} ORDER BY seq ASC LIMIT ?",
                    tuple(params + [limit + 1]),
                ).fetchall()
                has_more = len(rows) > limit
                rows = rows[:limit]
            else:
                rows = conn.execute(
                    f"SELECT * FROM messages WHERE {where} ORDER BY seq ASC",
                    tuple(params),
                ).fetchall()
                has_more = False
            messages = [_deserialize_message(r) for r in rows]

            if auto_ack and messages:
                msg_ids = [m["message_id"] for m in messages]
                messages = self._ack_messages_conn(
                    conn,
                    msg_ids,
                    acked_by=recipient_clean,
                    run_id=run_id,
                    recipient=recipient_clean,
                )

            return {"acked": acked_list, "messages": messages, "has_more": has_more}


    def ask_question(
        self,
        run_id: str,
        question: str,
        *,
        asker: str = "worker",
        recipient: str = DEFAULT_COORDINATOR_RECIPIENT,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        options: list[str] | None = None,
    ) -> dict[str, Any]:
        question_clean = _require_non_empty_str(question, "question")
        asker_clean = _require_non_empty_str(asker, "asker")
        recipient_clean = _require_non_empty_str(recipient, "recipient")
        options_list = _validate_str_list(options, "options")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            self._get_run_row(conn, run_id)
            resolved_task_id = task_id
            if dispatch_id is not None:
                disp_row = self._get_dispatch_row(conn, dispatch_id)
                if disp_row["run_id"] != run_id:
                    raise ValidationError(
                        f"Dispatch {dispatch_id!r} belongs to run {disp_row['run_id']!r}, not {run_id!r}"
                    )
                if disp_row["status"] in TERMINAL_DISPATCH_STATUSES:
                    raise ConflictError(
                        f"Cannot ask a question on settled dispatch {dispatch_id!r} "
                        f"(status={disp_row['status']!r})",
                        details={"dispatch_id": dispatch_id, "status": disp_row["status"]},
                    )
                if resolved_task_id is None:
                    resolved_task_id = disp_row["task_id"]
                elif resolved_task_id != disp_row["task_id"]:
                    raise ValidationError(
                        f"Dispatch {dispatch_id!r} belongs to task {disp_row['task_id']!r}, not {resolved_task_id!r}"
                    )

            msg = self._send_message_conn(
                conn,
                run_id,
                "question",
                recipient=recipient_clean,
                sender=asker_clean,
                task_id=resolved_task_id,
                dispatch_id=dispatch_id,
                subject="Question",
                body=question_clean,
                payload={
                    "question": question_clean,
                    "options": options_list,
                    "task_id": resolved_task_id,
                    "dispatch_id": dispatch_id,
                },
            )
            msg_id = msg["message_id"]
            question_id = f"q-{msg_id}"
            # Self-thread the question message so replies share thread_id == question message_id.
            conn.execute(
                "UPDATE messages SET thread_id = ? WHERE message_id = ?",
                (msg_id, msg_id),
            )
            conn.execute(
                "INSERT INTO questions "
                "(question_id, message_id, run_id, task_id, dispatch_id, asker, recipient, "
                "question, options_json, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)",
                (
                    question_id,
                    msg_id,
                    run_id,
                    resolved_task_id,
                    dispatch_id,
                    asker_clean,
                    recipient_clean,
                    question_clean,
                    json.dumps(options_list),
                    now,
                ),
            )
            updated_msg = _deserialize_message(
                conn.execute("SELECT * FROM messages WHERE message_id = ?", (msg_id,)).fetchone()
            )
            q_dict = _deserialize_question(self._get_question_row(conn, question_id))
            return {"question": q_dict, "message": updated_msg}


    def get_question(self, question_or_message_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_question(self._get_question_row(conn, question_or_message_id))


    def list_questions(
        self,
        *,
        run_id: str | None = None,
        dispatch_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, QUESTION_STATUSES, "question status")
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if dispatch_id is not None:
            clauses.append("dispatch_id = ?")
            params.append(dispatch_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM questions {where} ORDER BY created_at ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_question(r) for r in rows]


    def answer_question(
        self,
        question_or_message_id: str,
        body: str,
        *,
        answered_by: str = DEFAULT_COORDINATOR_RECIPIENT,
    ) -> dict[str, Any]:
        body_clean = _require_non_empty_str(body, "body")
        answered_by_clean = _require_non_empty_str(answered_by, "answered_by")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            q_row = self._get_question_row(conn, question_or_message_id)
            if q_row["status"] == "closed":
                raise ConflictError(
                    f"Question {q_row['question_id']!r} is closed because its dispatch settled.",
                    details={"question_id": q_row["question_id"], "status": "closed"},
                )
            if q_row["status"] == "answered":
                if q_row["answer_body"] == body_clean and q_row["answer_message_id"]:
                    ans_msg = _deserialize_message(
                        conn.execute(
                            "SELECT * FROM messages WHERE message_id = ?",
                            (q_row["answer_message_id"],),
                        ).fetchone()
                    )
                    return {
                        "question": _deserialize_question(q_row),
                        "message": ans_msg,
                        "duplicate": True,
                    }
                raise ConflictError(
                    f"Question {q_row['question_id']!r} already has a different answer.",
                    details={
                        "question_id": q_row["question_id"],
                        "existing_answer": q_row["answer_body"],
                    },
                )

            # Mark original question message acked when answered.
            conn.execute(
                "UPDATE messages SET acked_at = COALESCE(acked_at, ?), "
                "acked_by = COALESCE(acked_by, ?) WHERE message_id = ?",
                (now, answered_by_clean, q_row["message_id"]),
            )
            reply_msg = self._send_message_conn(
                conn,
                q_row["run_id"],
                "info",
                recipient=q_row["asker"],
                sender=answered_by_clean,
                task_id=q_row["task_id"],
                dispatch_id=q_row["dispatch_id"],
                subject="Re: Question",
                body=body_clean,
                payload={
                    "question_id": q_row["question_id"],
                    "question_message_id": q_row["message_id"],
                    "answer": body_clean,
                },
                thread_id=q_row["message_id"],
                reply_to=q_row["message_id"],
            )
            conn.execute(
                "UPDATE questions SET status = 'answered', answer_message_id = ?, "
                "answer_body = ?, answered_by = ?, answered_at = ? "
                "WHERE question_id = ? AND status = 'pending'",
                (
                    reply_msg["message_id"],
                    body_clean,
                    answered_by_clean,
                    now,
                    q_row["question_id"],
                ),
            )
            updated_q = _deserialize_question(self._get_question_row(conn, q_row["question_id"]))
            return {"question": updated_q, "message": reply_msg, "duplicate": False}


    def create_gate(
        self,
        task_id: str,
        question: str,
        *,
        options: list[str] | None = None,
        category: str = "direction",
        gate_id: str | None = None,
    ) -> dict[str, Any]:
        return self._create_gate(task_id, question, options=options, category=category, gate_id=gate_id)


    def _create_gate(
        self,
        task_id: str,
        question: str,
        *,
        options: list[str] | None = None,
        category: str = "direction",
        gate_id: str | None = None,
        effect_dispatch_id: str | None = None,
    ) -> dict[str, Any]:
        question_clean = _require_non_empty_str(question, "question")
        _validate_enum(category, GATE_CATEGORIES, "gate category")
        options_list = _validate_str_list(options, "options")
        explicit_id = (
            validate_safe_id(gate_id, "gate_id") if gate_id is not None else None
        )

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            task_row = self._get_task_row(conn, task_id)
            if task_row["status"] == "completed":
                raise ConflictError("Cannot create gate on a completed task")
            active_worker = conn.execute(
                "SELECT worker_id, dispatch_id, status, termination_pending FROM workers "
                "WHERE task_id = ? AND (status IN ('starting', 'running', 'stalled') OR termination_pending = 1) LIMIT 1",
                (task_id,),
            ).fetchone()
            if active_worker is not None and (
                active_worker["dispatch_id"] != effect_dispatch_id or active_worker["termination_pending"]
            ):
                raise ConflictError(
                    f"Cannot create gate on task {task_id!r} while worker {active_worker['worker_id']!r} "
                    f"is active or terminating (status={active_worker['status']!r}, "
                    f"termination_pending={bool(active_worker['termination_pending'])}); stop or settle it first.",
                    details={
                        "task_id": task_id,
                        "worker_id": active_worker["worker_id"],
                        "worker_status": active_worker["status"],
                        "termination_pending": bool(active_worker["termination_pending"]),
                    },
                )

            if explicit_id is not None:
                if conn.execute(
                    "SELECT 1 FROM gates WHERE gate_id = ?", (explicit_id,)
                ).fetchone():
                    raise ConflictError(f"Gate already exists: {explicit_id}")
                final_gate_id = explicit_id
            else:
                final_gate_id = ""
                for _ in range(32):
                    candidate = f"gate-{secrets.token_hex(4)}"
                    if not conn.execute(
                        "SELECT 1 FROM gates WHERE gate_id = ?", (candidate,)
                    ).fetchone():
                        final_gate_id = candidate
                        break
                if not final_gate_id:
                    final_gate_id = f"gate-{secrets.token_hex(6)}"

            try:
                conn.execute(
                    "INSERT INTO gates "
                    "(gate_id, run_id, task_id, category, question, options_json, "
                    "status, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, 'open', ?)",
                    (
                        final_gate_id,
                        task_row["run_id"],
                        task_id,
                        category,
                        question_clean,
                        json.dumps(options_list),
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ConflictError(f"Gate already exists: {final_gate_id}") from exc

            if effect_dispatch_id is None and task_row["status"] != "blocked":
                conn.execute(
                    "UPDATE tasks SET pre_block_status = ?, status = 'blocked', "
                    "updated_at = ? WHERE task_id = ?",
                    (task_row["status"], now, task_id),
                )
            elif effect_dispatch_id is None:
                conn.execute(
                    "UPDATE tasks SET updated_at = ? WHERE task_id = ?",
                    (now, task_id),
                )

            self._send_message_conn(
                conn,
                task_row["run_id"],
                "escalation",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=task_id,
                task_id=task_id,
                dispatch_id=task_row["current_dispatch_id"],
                subject=f"Gate opened ({category}): {task_row['slug']}",
                body=question_clean,
                payload={
                    "gate_id": final_gate_id,
                    "category": category,
                    "question": question_clean,
                    "options": options_list,
                },
            )

            return _deserialize_gate(self._get_gate_row(conn, final_gate_id))


    def get_gate(self, gate_id: str) -> dict[str, Any]:
        with self._connect(write=False) as conn:
            return _deserialize_gate(self._get_gate_row(conn, gate_id))


    def list_gates(
        self,
        run_id: str | None = None,
        task_id: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        if status is not None:
            _validate_enum(status, GATE_STATUSES, "gate status")
        clauses: list[str] = []
        params: list[Any] = []
        if run_id is not None:
            clauses.append("run_id = ?")
            params.append(run_id)
        if task_id is not None:
            clauses.append("task_id = ?")
            params.append(task_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM gates {where} ORDER BY created_at ASC, rowid ASC",
                tuple(params),
            ).fetchall()
            return [_deserialize_gate(r) for r in rows]


    def resolve_gate(
        self,
        gate_id: str,
        resolution: str,
        *,
        resolved_by: str = DEFAULT_COORDINATOR_RECIPIENT,
        notes: str = "",
        allow_custom: bool = False,
    ) -> dict[str, Any]:
        resolution_clean = _require_non_empty_str(resolution, "resolution")
        resolved_by_clean = _require_non_empty_str(resolved_by, "resolved_by")
        if not isinstance(notes, str):
            raise ValidationError("notes must be a string")

        now = utc_now_iso()
        with self._connect(write=True) as conn:
            gate_row = self._get_gate_row(conn, gate_id)
            if gate_row["status"] != "open":
                raise ConflictError(f"Gate is already resolved: {gate_id}")

            if conn.execute(
                "SELECT 1 FROM task_specs WHERE task_id = ? LIMIT 1", (gate_row["task_id"],),
            ).fetchone():
                self._outcome_coordinator()

            options = json.loads(gate_row["options_json"])
            if options and not allow_custom and resolution_clean not in options:
                raise ValidationError(
                    f"Resolution {resolution_clean!r} is not in allowed options {options!r}",
                    details={"options": options},
                )

            conn.execute(
                "UPDATE gates SET status = 'resolved', resolution = ?, "
                "resolved_by = ?, resolution_notes = ?, resolved_at = ? "
                "WHERE gate_id = ?",
                (resolution_clean, resolved_by_clean, notes, now, gate_id),
            )

            task_id = gate_row["task_id"]
            task_row = self._get_task_row(conn, task_id)
            remaining_open = self._open_gate_ids(conn, task_id)

            new_task_status = task_row["status"]
            if not remaining_open and new_task_status == "blocked":
                if self._unmet_dependencies(conn, task_id):
                    new_task_status = "pending"
                elif task_row["current_dispatch_id"] is not None:
                    new_task_status = task_row["pre_block_status"] or "dispatched"
                else:
                    new_task_status = "ready"
                conn.execute(
                    "UPDATE tasks SET status = ?, pre_block_status = NULL, updated_at = ? WHERE task_id = ?",
                    (new_task_status, now, task_id),
                )

            body = f"Resolution: {resolution_clean}"
            if notes:
                body = f"{body}\nNotes: {notes}"
            gate_payload: dict[str, Any] = {
                "gate_id": gate_id,
                "resolution": resolution_clean,
                "resolved_by": resolved_by_clean,
                "notes": notes,
                "task_status": new_task_status,
            }
            self._send_message_conn(
                conn,
                gate_row["run_id"],
                "info",
                recipient=DEFAULT_COORDINATOR_RECIPIENT,
                sender=resolved_by_clean,
                task_id=task_id,
                dispatch_id=task_row["current_dispatch_id"],
                subject=f"Gate resolved: {gate_id}",
                body=body,
                payload=gate_payload,
            )

            updated_gate = _deserialize_gate(self._get_gate_row(conn, gate_id))
            return {"gate": updated_gate, "task_status": new_task_status}


    @staticmethod
    def _hash_mutation_payload(payload: dict[str, Any]) -> str:
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode(
            "utf-8"
        )
        return hashlib.sha256(encoded).hexdigest()


    def _inspect_pending_receipt_conn(
        self, conn: sqlite3.Connection, existing: sqlite3.Row
    ) -> tuple[str, dict[str, Any] | None]:
        """Inspect a 'pending' mutation receipt to detect crashed owners vs active callers.

        Returns:
          ('alive', None) if an active owner still holds the slot (or owner is unknown),
          ('recovered', response_dict) if the crashed owner already registered a worker,
          ('reclaimed', None) if the crashed owner died before side effects and the row was deleted.
        """
        raw = existing["response_json"]
        meta: dict[str, Any] = {}
        if raw:
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    meta = parsed
            except json.JSONDecodeError:
                meta = {}

        owner_pid = meta.get("_owner_pid")
        if not isinstance(owner_pid, int) or isinstance(owner_pid, bool):
            return "alive", None
        if is_pid_alive(owner_pid):
            owner_token = meta.get("_owner_start_token")
            if isinstance(owner_token, str) and owner_token:
                current_token = get_process_start_token(owner_pid)
                if current_token is None or current_token == owner_token:
                    return "alive", None
                # OS recycled owner_pid; proceed with dead-owner recovery/reclaim.
            else:
                return "alive", None

        # Owner process is dead (e.g. SIGKILL mid-flight).
        worker_id = meta.get("_worker_id")
        if isinstance(worker_id, str) and worker_id:
            w_row = conn.execute(
                "SELECT * FROM workers WHERE worker_id = ?", (worker_id,)
            ).fetchone()
            if w_row is not None:
                d_row = conn.execute(
                    "SELECT * FROM dispatches WHERE dispatch_id = ?", (w_row["dispatch_id"],)
                ).fetchone()
                if d_row is not None:
                    disp = self._hydrate_dispatch(conn, d_row)
                    recovered: dict[str, Any] = {
                        "dispatch": disp,
                        "worker": _deserialize_worker(w_row),
                        "launch_spec": meta.get("_launch_spec"),
                    }
                    now = utc_now_iso()
                    conn.execute(
                        "UPDATE mutation_receipts SET state = 'completed', response_json = ?, "
                        "updated_at = ? WHERE request_id = ?",
                        (json.dumps(recovered, sort_keys=True, default=str), now, existing["request_id"]),
                    )
                    return "recovered", recovered

        conn.execute(
            "DELETE FROM mutation_receipts WHERE request_id = ? AND state = 'pending'",
            (existing["request_id"],),
        )
        return "reclaimed", None


    def begin_mutation_receipt(
        self,
        request_id: str,
        method: str,
        payload: dict[str, Any],
        *,
        legacy_payloads: list[dict[str, Any]] | None = None,
    ) -> tuple[str, dict[str, Any] | None]:
        """Claim a mutation idempotency slot.

        Returns ('started', None) if newly claimed, or ('completed', cached_response) if
        replaying an identical completed (or crash-recovered) request. Raises ConflictError
        on payload mismatch or live concurrent duplicate.

        `legacy_payloads` lists historical encodings of the SAME logical request (e.g. a
        pre-release draft that hashed an explicit null field). They are accepted only when
        matching an existing receipt; new receipts always store the canonical `payload` hash.
        """
        req_clean = _require_non_empty_str(request_id, "request_id")
        method_clean = _require_non_empty_str(method, "method")
        payload_hash = self._hash_mutation_payload(payload)
        accepted_hashes = {payload_hash}
        for legacy in legacy_payloads or ():
            accepted_hashes.add(self._hash_mutation_payload(legacy))
        now = utc_now_iso()
        owner_meta: dict[str, Any] = {"_owner_pid": os.getpid()}
        owner_token = get_process_start_token(os.getpid())
        if owner_token is not None:
            owner_meta["_owner_start_token"] = owner_token
        pending_meta = json.dumps(owner_meta, sort_keys=True)

        with self._connect(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if existing is not None:
                if existing["method"] != method_clean or existing["payload_hash"] not in accepted_hashes:
                    raise ConflictError(
                        f"Mutation request {req_clean!r} was already used with different method or input.",
                        details={
                            "reason": "request_mismatch",
                            "request_id": req_clean,
                            "recorded_method": existing["method"],
                        },
                    )
                if existing["state"] == "completed":
                    cached = (
                        json.loads(existing["response_json"])
                        if existing["response_json"] is not None
                        else {}
                    )
                    return "completed", cached
                disp_state, recovered = self._inspect_pending_receipt_conn(conn, existing)
                if disp_state == "recovered":
                    assert recovered is not None
                    return "completed", recovered
                if disp_state == "alive":
                    raise ConflictError(
                        f"Mutation request {req_clean!r} is already in progress.",
                        details={"reason": "request_pending", "request_id": req_clean},
                    )
            conn.execute(
                "INSERT INTO mutation_receipts "
                "(request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, ?, ?, 'pending', ?, ?, ?)",
                (req_clean, method_clean, payload_hash, pending_meta, now, now),
            )
            return "started", None


    def checkpoint_mutation_receipt(
        self, request_id: str, checkpoint: dict[str, Any]
    ) -> None:
        """Persist crash-recovery metadata on an in-flight 'pending' mutation receipt."""
        req_clean = _require_non_empty_str(request_id, "request_id")
        meta = dict(checkpoint)
        meta["_owner_pid"] = os.getpid()
        owner_token = get_process_start_token(os.getpid())
        if owner_token is not None:
            meta["_owner_start_token"] = owner_token
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            conn.execute(
                "UPDATE mutation_receipts SET response_json = ?, updated_at = ? "
                "WHERE request_id = ? AND state = 'pending'",
                (json.dumps(meta, sort_keys=True, default=str), now, req_clean),
            )


    def complete_mutation_receipt(
        self, request_id: str, response: dict[str, Any]
    ) -> dict[str, Any]:
        req_clean = _require_non_empty_str(request_id, "request_id")
        now = utc_now_iso()
        with self._connect(write=True) as conn:
            conn.execute(
                "UPDATE mutation_receipts SET state = 'completed', response_json = ?, "
                "updated_at = ? WHERE request_id = ?",
                (json.dumps(response, sort_keys=True, default=str), now, req_clean),
            )
            row = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"Mutation request not found: {req_clean}")
            return _deserialize_mutation_receipt(row)


    def discard_mutation_receipt(self, request_id: str) -> None:
        req_clean = _require_non_empty_str(request_id, "request_id")
        with self._connect(write=True) as conn:
            conn.execute(
                "DELETE FROM mutation_receipts WHERE request_id = ? AND state = 'pending'",
                (req_clean,),
            )


    def execute_idempotent(
        self,
        request_id: str | None,
        method: str,
        payload: dict[str, Any],
        fn: Callable[[], dict[str, Any]],
        *,
        atomic: bool = True,
    ) -> tuple[dict[str, Any], bool]:
        """Run fn() once per (request_id, method, payload); replay stored JSON on repeat.

        When atomic=True (default, suitable for pure SQLite mutations), the idempotency check,
        fn() write, and completed mutation receipt commit in a single BEGIN IMMEDIATE transaction
        so crashes or SIGKILL can never leave stuck 'pending' rows or unrecorded duplicates.
        """
        if request_id is None:
            return fn(), False
        if not atomic:
            state, cached = self.begin_mutation_receipt(request_id, method, payload)
            if state == "completed":
                assert cached is not None
                return cached, True
            try:
                result = fn()
            except BaseException:
                self.discard_mutation_receipt(request_id)
                raise
            self.complete_mutation_receipt(request_id, result)
            return result, False

        req_clean = _require_non_empty_str(request_id, "request_id")
        method_clean = _require_non_empty_str(method, "method")
        payload_hash = self._hash_mutation_payload(payload)
        with self._connect(write=True) as conn:
            existing = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if existing is not None:
                if existing["method"] != method_clean or existing["payload_hash"] != payload_hash:
                    raise ConflictError(
                        f"Mutation request {req_clean!r} was already used with different method or input.",
                        details={
                            "reason": "request_mismatch",
                            "request_id": req_clean,
                            "recorded_method": existing["method"],
                        },
                    )
                if existing["state"] == "completed":
                    cached = (
                        json.loads(existing["response_json"])
                        if existing["response_json"] is not None
                        else {}
                    )
                    return cached, True
                disp_state, recovered = self._inspect_pending_receipt_conn(conn, existing)
                if disp_state == "recovered":
                    assert recovered is not None
                    return recovered, True
                if disp_state == "alive":
                    raise ConflictError(
                        f"Mutation request {req_clean!r} is already in progress.",
                        details={"reason": "request_pending", "request_id": req_clean},
                    )

            result = fn()
            now = utc_now_iso()
            conn.execute(
                "INSERT INTO mutation_receipts "
                "(request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, ?, ?, 'completed', ?, ?, ?)",
                (
                    req_clean,
                    method_clean,
                    payload_hash,
                    json.dumps(result, sort_keys=True, default=str),
                    now,
                    now,
                ),
            )
            return result, False


    def get_mutation_receipt(self, request_id: str) -> dict[str, Any]:
        req_clean = _require_non_empty_str(request_id, "request_id")
        with self._connect(write=False) as conn:
            row = conn.execute(
                "SELECT * FROM mutation_receipts WHERE request_id = ?", (req_clean,)
            ).fetchone()
            if row is None:
                raise NotFoundError(f"Mutation request not found: {req_clean}")
            return _deserialize_mutation_receipt(row)


    def list_mutation_receipts(self, *, limit: int = 50) -> list[dict[str, Any]]:
        if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
            raise ValidationError("limit must be a positive integer", details={"limit": limit})
        with self._connect(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM mutation_receipts ORDER BY updated_at DESC, rowid DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [_deserialize_mutation_receipt(r) for r in rows]

