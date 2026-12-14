"""Core enums, constants, and timestamp helpers for mao."""

from __future__ import annotations

from datetime import datetime, timezone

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
)
WORKER_STATUSES = (
    "starting",
    "running",
    "exited",
    "stopped",
    "timed_out",
    "stalled",
    "released",
)
MESSAGE_KINDS = ("worker_done", "escalation", "question", "heartbeat", "info")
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
DEFAULT_COORDINATOR_RECIPIENT = "coordinator"


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_today_str() -> str:
    """Return current UTC date as YYYY-MM-DD."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")
