"""Core enums, constants, and timestamp helpers for mao."""

from __future__ import annotations

from datetime import datetime, timezone

SCHEMA_VERSION = 2

RUN_STATUSES = ("active", "stopped", "completed")
TASK_STATUSES = (
    "pending",
    "ready",
    "dispatched",
    "running",
    "completed",
    "failed",
    "blocked",
)
DISPATCH_STATUSES = (
    "created",
    "running",
    "completed",
    "failed",
    "stopped",
    "stalled",
    "unverified",
    "circuit_broken",
)
TERMINAL_DISPATCH_STATUSES = (
    "completed",
    "failed",
    "stopped",
    "unverified",
    "circuit_broken",
)
WORKER_STATUSES = (
    "starting",
    "running",
    "exited",
    "stopped",
    "timed_out",
    "stalled",
    "released",
    "abandoned",
)
ACTIVE_WORKER_STATUSES = ("starting", "running", "stalled")
TERMINAL_WORKER_STATUSES = (
    "exited",
    "stopped",
    "timed_out",
    "released",
    "abandoned",
)
LIVENESS_VERDICTS = ("live", "exited", "unverifiable")
MESSAGE_KINDS = ("worker_done", "escalation", "question", "heartbeat", "info")
QUESTION_STATUSES = ("pending", "answered", "closed")
GATE_STATUSES = ("open", "resolved")
GATE_CATEGORIES = (
    "spending",
    "sending",
    "deleting",
    "permissions",
    "direction",
    "other",
)
RECEIPT_OUTCOMES = ("succeeded", "failed")
VERIFICATION_STATUSES = ("unverified", "verified", "internal-only")
ADAPTER_NAMES = ("claude", "agy", "generic")

DEFAULT_TIMEOUT_SEC = 1800
DEFAULT_STALL_TIMEOUT_SEC = 300
DEFAULT_CIRCUIT_BREAK_FAILURES = 3
DEFAULT_COORDINATOR_RECIPIENT = "coordinator"


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_today_str() -> str:
    """Return current UTC date as YYYY-MM-DD."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")
