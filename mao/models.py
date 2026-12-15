"""Core enums, constants, and timestamp helpers for mao."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path

SCHEMA_VERSION = 3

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
DEFAULT_STARTUP_GRACE_SEC = 30
DEFAULT_CIRCUIT_BREAK_FAILURES = 3
DEFAULT_COORDINATOR_RECIPIENT = "coordinator"


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_today_str() -> str:
    """Return current UTC date as YYYY-MM-DD."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _is_proc_stat_dead(stat_content: str) -> bool:
    """Return True if Linux /proc/<pid>/stat content reports a zombie or dead process."""
    rparen = stat_content.rfind(")")
    if rparen == -1:
        return False
    fields = stat_content[rparen + 1 :].split()
    return bool(fields) and fields[0] in ("Z", "X", "x")


def is_pid_alive(pid: int | None) -> bool:
    """Return True if a live (non-zombie) POSIX process with the given PID currently exists."""
    if pid is None or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False

    # On Linux/procfs, a dead unreaped child (zombie 'Z') still answers kill(pid, 0).
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        if stat_path.is_file():
            content = stat_path.read_text(encoding="utf-8", errors="replace")
            if _is_proc_stat_dead(content):
                return False
    except OSError:
        pass
    return True
