"""Validation and digests for the outcome-v2 protocol."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Any

from mao.errors import ConflictError, ValidationError
from mao.models import open_regular_nofollow, validate_safe_id


PROTOCOLS = ("outcome-v2",)


def require_current_protocol(protocol: str) -> None:
    if protocol == "one-v1":
        raise ConflictError(
            "one-v1 dispatches are historical. Use a new --state-dir for outcome-v2 execution",
            details={"reason": "legacy_dispatch_protocol"},
        )
    if protocol not in PROTOCOLS:
        raise ValidationError(f"Unsupported dispatch protocol {protocol!r}")


COMPLETIONS = ("complete", "no_op", "partial", "failed", "unknown")
REVIEW_VERDICTS = ("pass", "fail", "waived")
EFFECT_STATES = ("planned", "approved", "in_flight", "confirmed", "failed", "unknown", "unmediated")
WORKSPACE_KINDS = ("task_dir", "existing_dir", "git_worktree", "remote_host", "container")
RISKS = ("low", "medium", "high", "critical")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValidationError(f"Duplicate JSON field {key!r}")
        obj[key] = value
    return obj


def parse_json(raw: str) -> Any:
    try:
        value = json.loads(raw, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError) as exc:
        raise ValidationError(f"Invalid outcome JSON: {exc}") from exc
    canonical_json(value)
    return value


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
    try:
        _validate_json(value)
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
        # SQLite text and hashes must represent Unicode scalar values consistently.
        json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
        return raw
    except (ValueError, RecursionError) as exc:
        raise ValidationError(f"Invalid JSON value: {exc}") from exc


def digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def require_digest(value: Any, field: str) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValidationError(f"{field} must be a lowercase SHA-256 hex digest")
    return value


def _object(value: Any, field: str, required: str, optional: str = "") -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValidationError(f"{field} must be an object")
    required_keys = set(required.split())
    unknown = value.keys() - required_keys - set(optional.split())
    missing = required_keys - value.keys()
    if unknown or missing:
        raise ValidationError(f"{field} has unknown fields {sorted(unknown)} or missing fields {sorted(missing)}")
    return value


def _text(value: Any, field: str) -> None:
    if not isinstance(value, str) or not value.strip() or value != value.strip() or "\x00" in value:
        raise ValidationError(f"{field} must be a non-empty string without surrounding whitespace or NUL")


def _choice(value: Any, choices: tuple[str, ...], field: str) -> None:
    if value not in choices:
        raise ValidationError(f"{field} must be one of {', '.join(choices)}")


def _identifier(value: Any, field: str) -> str:
    cleaned = validate_safe_id(value, field)
    if value != cleaned:
        raise ValidationError(f"{field} cannot contain surrounding whitespace")
    return cleaned


def _items(value: Any, field: str, required: str, optional: str = "") -> list[dict[str, Any]]:
    if not isinstance(value, list):
        raise ValidationError(f"{field} must be an array")
    seen = set()
    for item in value:
        _object(item, field, required, optional)
        item_id = _identifier(item["id"], f"{field}.id")
        if item_id in seen:
            raise ValidationError(f"Duplicate {field}.id {item_id!r}")
        seen.add(item_id)
        if "kind" in item:
            _identifier(item["kind"], f"{field}.kind")
        if "params" in item and not isinstance(item["params"], dict):
            raise ValidationError(f"{field}.params must be an object")
    return sorted(value, key=lambda item: item["id"])


def canonical_task_spec(spec: Any) -> tuple[str, str]:
    """Return canonical JSON and SHA-256 for a validated, version-independent TaskSpec."""
    if isinstance(spec, str):
        spec = parse_json(spec)
    canonical_json(spec)
    spec = dict(_object(
        spec, "TaskSpec", "family workspace required_outcomes checks",
        "profile allow_no_op partial_policy effects risk probe",
    ))
    _identifier(spec["family"], "family")
    if "profile" in spec:
        _identifier(spec["profile"], "profile")
    workspace = _object(spec["workspace"], "workspace", "kind ref access")
    _choice(workspace["kind"], WORKSPACE_KINDS, "workspace.kind")
    _text(workspace["ref"], "workspace.ref")
    _choice(workspace["access"], ("read", "write"), "workspace.access")

    spec.setdefault("allow_no_op", False)
    if type(spec["allow_no_op"]) is not bool:
        raise ValidationError("allow_no_op must be a boolean")
    spec.setdefault("partial_policy", "reject")
    _choice(spec["partial_policy"], ("reject", "retry"), "partial_policy")
    spec.setdefault("risk", "low")
    _choice(spec["risk"], RISKS, "risk")
    spec["required_outcomes"] = _items(spec["required_outcomes"], "required_outcomes", "id kind", "params")
    if not spec["required_outcomes"]:
        raise ValidationError("required_outcomes must name at least one item")
    spec["checks"] = _items(spec["checks"], "checks", "id kind required", "params")
    for check in spec["checks"]:
        if type(check["required"]) is not bool:
            raise ValidationError("checks.required must be a boolean")
    if "probe" in spec:
        binding = _object(spec["probe"], "probe", "suite_version suite_sha256 case_id probe_run_id unit_id effort")
        for key in ("suite_version", "case_id", "probe_run_id", "unit_id", "effort"):
            _identifier(binding[key], f"probe.{key}")
        require_digest(binding["suite_sha256"], "probe.suite_sha256")
        if not any(
            check["id"] == "review" and check["kind"] in ("reviewer", "human") and check["required"]
            for check in spec["checks"]
        ):
            raise ValidationError("Probe TaskSpec requires an independent 'review' check")

    spec["effects"] = _items(spec.get("effects", []), "effects", "id kind target action risk", "params")
    from mao.effect_providers import validate_effect

    forward_effects = {
        effect["id"]: effect for effect in spec["effects"] if "compensates" not in effect.get("params", {})
    }
    for effect in spec["effects"]:
        _text(effect["target"], "effects.target")
        _text(effect["action"], "effects.action")
        _choice(effect["risk"], RISKS, "effects.risk")
        if RISKS.index(effect["risk"]) > RISKS.index(spec["risk"]):
            raise ValidationError("Effect risk exceeds the TaskSpec risk")
        validate_effect(effect)
        if "compensates" in effect.get("params", {}):
            original = forward_effects.get(_identifier(effect["params"]["compensates"], "effects.compensates"))
            if original is None or RISKS.index(effect["risk"]) < RISKS.index(original["risk"]):
                raise ValidationError("Compensation requires a separate effect at least as risky as its original")
    if (spec["effects"] or spec["allow_no_op"] or spec["risk"] in ("high", "critical")) and not any(
        check["required"] for check in spec["checks"]
    ):
        raise ValidationError("Effects, no_op, and high-risk specs require an independent check")
    raw = canonical_json(spec)
    return raw, hashlib.sha256(raw.encode("utf-8")).hexdigest()


def dispatch_plan(spec: dict[str, Any], spec_sha: str) -> dict[str, Any]:
    """Describe a frozen TaskSpec for offline routing without copying provider params."""
    return {
        "protocol": "outcome-v2", "spec_sha": spec_sha, "family": spec["family"],
        "profile": spec.get("profile"),
        "checks": [{key: check[key] for key in ("id", "kind", "required")} for check in spec["checks"]],
        "effects": [{key: effect[key] for key in ("id", "kind", "target", "action", "risk")} for effect in spec["effects"]],
    }


def canonical_declaration(value: Any, spec: dict[str, Any]) -> str:
    canonical_json(value)
    declaration = dict(_object(value, "declaration", "items", "summary remaining_work"))
    for field in ("summary", "remaining_work"):
        if field in declaration:
            _text(declaration[field], f"declaration.{field}")
    declared = _items(declaration["items"], "declaration.items", "id", "kind ref digest")
    kinds = {item["id"]: item["kind"] for item in spec["required_outcomes"]}
    for item in declared:
        if item["id"] not in kinds or ("kind" in item and item["kind"] != kinds[item["id"]]):
            raise ValidationError(f"Undeclared TaskSpec outcome ID or kind: {item['id']!r}")
        if "ref" in item:
            _text(item["ref"], "declaration.items.ref")
            path = Path(item["ref"])
            if path.is_absolute() or "\\" in item["ref"] or ".." in path.parts:
                raise ValidationError("declaration.items.ref cannot traverse directories")
        if "digest" in item:
            require_digest(item["digest"], "declaration.items.digest")
    declaration["items"] = declared
    return canonical_json(declaration)


def declaration_path(root: str | Path, dispatch_id: str) -> Path:
    return Path(root) / f"{dispatch_id}.outcome.json"


def brief_sha(path: str) -> str:
    try:
        fd = open_regular_nofollow(Path(path), os.O_RDONLY | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as brief:
            before = os.fstat(brief.fileno())
            sha = hashlib.sha256()
            for block in iter(lambda: brief.read(65536), b""):
                sha.update(block)
            after = os.fstat(brief.fileno())
            current = os.stat(path, follow_symlinks=False)
            if not os.path.samestat(after, current) or (
                before.st_size, before.st_mtime_ns, before.st_ctime_ns
            ) != (after.st_size, current.st_mtime_ns, current.st_ctime_ns):
                raise ConflictError("Task brief changed while hashing")
    except OSError as exc:
        raise ConflictError(f"Cannot hash the TaskSpec brief {path!r}: {exc}") from exc
    return sha.hexdigest()


def local_workspace_identity(root: str) -> dict[str, int]:
    try:
        st = os.stat(root, follow_symlinks=False)
    except OSError as exc:
        raise ValidationError(f"Workspace root is inaccessible: {root!r}") from exc
    if not stat.S_ISDIR(st.st_mode):
        raise ValidationError(f"Workspace root must be a directory: {root!r}")
    return {"device": st.st_dev, "inode": st.st_ino}


def roots_overlap(left: str, right: str) -> bool:
    left, right = left.rstrip("/") or "/", right.rstrip("/") or "/"
    return left == right or left.startswith(right.rstrip("/") + "/") or right.startswith(left.rstrip("/") + "/")


def settlement_seal(subject_digest: str, reviews: list[dict[str, Any]], receipt: dict[str, Any] | None) -> str:
    return digest({"protocol": "outcome-v2", "subject": subject_digest, "reviews": reviews, "receipt": receipt})
