"""Durable SQLite state store and DAG engine for mao (facade over mao.store mixins)."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
import time

from mao import task_profiles
from mao.models import SCHEMA_VERSION
from mao.store.connection import ConnectionMixin
from mao.store.dag import DagMixin
from mao.store.execution import ExecutionMixin
from mao.store.messaging import MessagingMixin
from mao.store.outcomes import OutcomesMixin
from mao.store.schema import (
    _ACTIVE_WORKER_STATUSES,
    _ALLOWED_WORKER_UPDATE_FIELDS,
    _DISPATCHES_TABLE_SQL,
    _DISPATCH_BINDING_COLUMNS,
    _EFFECT_EVENTS_TABLE_SQL,
    _LEGAL_DISPATCH_TRANSITIONS,
    _LEGAL_WORKER_TRANSITIONS,
    _MUTATION_RECEIPTS_TABLE_SQL,
    _OUTCOME_REQUIRED_COLUMNS,
    _OUTCOME_REQUIRED_CONSTRAINTS,
    _OUTCOME_REQUIRED_INDEXES,
    _OUTCOME_REQUIRED_TRIGGERS,
    _OUTCOME_SCHEMA_STATEMENTS,
    _QUESTIONS_TABLE_SQL,
    _REQUIRED_INDEXES,
    _REQUIRED_INDEX_SPECS,
    _REQUIRED_TABLE_COLUMNS,
    _REQUIRED_TABLE_DDL_TOKENS,
    _SCHEMA_STATEMENTS,
    _WORKERS_TABLE_SQL,
    _WORKTREES_TABLE_SQL,
    _deserialize_gate,
    _deserialize_message,
    _deserialize_mutation_receipt,
    _deserialize_question,
    _deserialize_receipt,
    _deserialize_run,
    _deserialize_worker,
    _inspect_schema_gaps_conn,
    SchemaMixin,
)


class MaoStore(ConnectionMixin, SchemaMixin, DagMixin, ExecutionMixin, MessagingMixin, OutcomesMixin):
    """SQLite-backed state store and DAG coordinator for mao."""


def open_store(state_dir: str | Path, *, attempts: int = 20) -> MaoStore:
    """Open MaoStore, retrying transient WAL initialization locks from parallel commands."""
    import sqlite3

    for attempt in range(attempts):
        try:
            return MaoStore(state_dir)
        except sqlite3.OperationalError as exc:
            if "database is locked" not in str(exc) or attempt == attempts - 1:
                raise
            time.sleep(0.05)
    raise AssertionError("unreachable")


__all__ = [
    "MaoStore",
    "SCHEMA_VERSION",
    "open_store",
    "_EFFECT_EVENTS_TABLE_SQL",
    "_REQUIRED_INDEXES",
    "_REQUIRED_TABLE_COLUMNS",
    "_SCHEMA_STATEMENTS",
    "_deserialize_worker",
    "_inspect_schema_gaps_conn",
]
