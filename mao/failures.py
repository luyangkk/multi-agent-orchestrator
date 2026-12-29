"""Conservative operational failure signals. Quality and fault require human evidence."""

from __future__ import annotations

import os
from pathlib import Path
import re

from mao.errors import MaoError
from mao.models import open_regular_nofollow


# Line numbers, test counts and quota pool names are common in worker logs.
_QUOTA = re.compile(
    r"\b(?:http(?:/\d+(?:\.\d+)?|error)?|status(?:[ _-]?code)?|code|error|api)"
    r"[ \t\"':=-]+429\b"
    r"|\b429[ \t:,-]+(?:too many|rate)\b"
    r"|\b(?:insufficient_quota|out of quota|exceeded (?:your )?(?:current )?quota|"
    r"quotas?[ _-]+(?:is |has been )?(?:exceeded|exhausted|limit|reached|error)|"
    r"rate[ _-]?limit(?:ed|ing|s|_exceeded)?|too many requests|resource_exhausted)\b"
    r"|配额已?(?:不足|耗尽|超限|用尽)|(?:触发了?|遭遇|被|已)限流|限流(?:中|错误|了)", re.I
)
_INFRA = re.compile(
    r"\b(?:permission(?:s)? (?:denied|error|required)|permissionerror|access denied|"
    r"operation not permitted|eacces|eperm|failed to (?:launch|spawn|start)|spawn_failed|"
    r"command not found|supervisor crashed|permission that headless mode cannot prompt for)\b"
    r"|权限不足|权限被拒", re.I
)
_TRUNCATION = re.compile(
    r"\b(?:timeout|timed out|truncated|(?:missing|without|no) (?:completion )?receipt)\b"
    r"|超时|缺回执", re.I
)


def _log_tail(path: str) -> str:
    """A CLI may report a rate limit only on stderr and exit without a receipt."""
    try:
        fd = open_regular_nofollow(Path(path), os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        try:
            size = os.fstat(fd).st_size
            os.lseek(fd, max(0, size - 4096), os.SEEK_SET)
            return os.read(fd, 4096).decode("utf-8", errors="replace")
        finally:
            os.close(fd)
    except (OSError, ValueError, MaoError):
        return ""  # Log diagnostics must never prevent settlement.


def classify_failure(
    message: str,
    *,
    termination_reason: str | None = None,
    missing_receipt: bool = False,
    log_file: str | None = None,
) -> tuple[str, str] | None:
    """Return a class and a fixed signal label, never copy raw worker output."""
    if termination_reason in ("spawn_failed", "supervisor_crashed"):
        return "INFRA", termination_reason
    if termination_reason in ("timeout", "startup_timeout"):
        return "TRUNCATION", termination_reason
    if _QUOTA.search(message):
        return "QUOTA", "quota_or_rate_limit"
    if _INFRA.search(message):
        return "INFRA", "permission_or_launch"
    if missing_receipt and log_file:
        tail = _log_tail(log_file)
        if _QUOTA.search(tail):
            return "QUOTA", "quota_or_rate_limit_in_log"
        if _INFRA.search(tail):
            return "INFRA", "permission_or_launch_in_log"
    if missing_receipt:
        return "TRUNCATION", "missing_receipt"
    if _TRUNCATION.search(message):
        return "TRUNCATION", "timeout_or_incomplete"
    return None
