"""Shared canonical JSON serialization, hashing, and strict parsing primitives."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from mao.errors import ValidationError

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValidationError(f"Duplicate JSON field {key!r}")
        obj[key] = value
    return obj


def _validate_json(value: Any) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValidationError("JSON object keys must be strings")
            _validate_json(item)
    elif isinstance(value, list):
        for item in value:
            _validate_json(item)
    elif value is not None and type(value) not in (str, bool, int, float):
        raise ValidationError("Expected a JSON value")


def canonical_json(value: Any) -> str:
    """Serialize a strict JSON value deterministically (UTF-8 clean, finite numbers)."""
    try:
        _validate_json(value)
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
        # SQLite text and hashes must represent Unicode scalar values consistently.
        json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
        return raw
    except (ValueError, RecursionError) as exc:
        raise ValidationError(f"Invalid JSON value: {exc}") from exc


def sha256_digest(value: Any) -> str:
    """Return the lowercase SHA-256 hex digest of canonical_json(value)."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def parse_json_unique(raw: str, *, source_label: str = "JSON") -> Any:
    """Parse JSON rejecting duplicate object keys, non-finite numbers, and invalid surrogates."""
    try:
        value = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError) as exc:
        raise ValidationError(f"Invalid {source_label}: {exc}") from exc
    canonical_json(value)
    return value


def require_hex64(value: Any, field: str) -> str:
    """Validate that value is a 64-character lowercase hexadecimal SHA-256 digest."""
    if not isinstance(value, str) or _HEX64_RE.fullmatch(value) is None:
        raise ValidationError(f"{field} must be a lowercase SHA-256 hex digest")
    return value
