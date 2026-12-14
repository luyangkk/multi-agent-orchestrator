"""Domain exceptions for mao."""

from __future__ import annotations


class MaoError(Exception):
    """Base error for all mao domain and runtime failures."""

    exit_code: int = 1
    code: str = "mao_error"

    def __init__(self, message: str, *, details: dict | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


class ValidationError(MaoError):
    exit_code = 2
    code = "validation_error"


class NotFoundError(MaoError):
    exit_code = 3
    code = "not_found"


class CycleError(MaoError):
    exit_code = 4
    code = "dag_cycle"


class ConflictError(MaoError):
    exit_code = 5
    code = "conflict"


class BlockedError(MaoError):
    exit_code = 6
    code = "blocked"


class SafetyError(MaoError):
    exit_code = 7
    code = "safety_violation"
