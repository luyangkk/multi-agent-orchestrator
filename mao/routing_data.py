"""Validation of the data shared by registration and offline planning."""

from __future__ import annotations

from datetime import datetime
import re
from typing import Any

from mao.errors import ValidationError
from mao.models import validate_pool_policy, validate_safe_id


DIMS = (
    "coupled_implementation", "mechanical_execution", "adversarial_review",
    "adjudication", "verifiable_research", "long_context_multimodal",
)
TOOLS = ("files", "shell", "network", "isolation")
ACCESS = ("none", "read", "write")
ENFORCEMENT = ("denied", "advisory", "enforced")
SENSITIVITY = ("public", "internal", "restricted")
DIRECT = "direct-write"
PATCH = "patch+isolated-executor"
COLLECTION = {
    "profile": "capability_profiles", "node": "runtime_nodes",
    "pool": "quota_pools", "unit": "agents",
}
_SECRET = re.compile(
    r"secret|password|passwd|token|credential|api[_-]?key|private[_-]?key|cookie|authorization|bearer",
    re.I,
)
_SECRET_ASSIGNMENT_KEY = (
    r"(?:[a-z0-9]+[_-])*"
    r"(?:secret(?:[_-]?key)?|password|passwd|token|credential|api[_-]?key|private[_-]?key|cookie|authorization)"
)
_SECRET_FLAG = re.compile(rf"--{_SECRET_ASSIGNMENT_KEY}", re.I)
_SECRET_TEXT_ASSIGNMENT = re.compile(
    rf"\b{_SECRET_ASSIGNMENT_KEY}\b['\"]?"
    r"\s*[:=]\s*['\"]?"
    r"(?!(?:none|null|redacted|removed|placeholder|allowed|denied|granted|required|optional|"
    r"verified|valid|invalid|ok|okay)(?![^\s,;'\"]))"
    r"[^\s,;'\"]+",
    re.I,
)
# A bare space can also introduce prose. Require a literal with credential-like structure
# in these contexts, where there is no assignment separator or parsed argv boundary.
_SECRET_TEXT_LITERAL = re.compile(
    rf"(?:(?<![\w-])--{_SECRET_ASSIGNMENT_KEY}\b|\b(?:password|passwd)[ \t]+is\b)"
    r"[ \t]+['\"\x60]?"
    r"(?=[A-Za-z0-9]*[0-9])(?=[A-Za-z0-9]*[A-Za-z])"
    r"[A-Za-z0-9]{6,}(?:[._~+/=-][A-Za-z0-9]+)*=*(?![\w-])",
    re.I,
)
_BEARER_TOKEN = re.compile(
    r"\bbearer\s+"
    r"(?!(?:authentication|auth|header|scheme|flow|prefix|credentials|redacted|none|"
    r"placeholder|tokens?)(?![A-Za-z0-9._~+/=-]))"
    r"[A-Za-z0-9._~+/=-]+",
    re.I,
)
_PRIVATE_KEY_MARKER = re.compile(r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----", re.I)
_URL_USERINFO_SECRET = re.compile(
    r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s/@:]*:[^\s/@]+@"
)
_VERSION = re.compile(
    r"[0-9]{1,8}(?:\.[0-9]{1,8}){1,3}"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
_MAX_VERSION_LENGTH = 64


def require(condition: Any, message: str) -> None:
    if not condition:
        raise ValidationError(message)


def fields(value: Any, required: tuple, optional: tuple = ()) -> None:
    require(isinstance(value, dict), "Expected a JSON object")
    missing = set(required) - value.keys()
    require(not missing, f"Missing fields: {', '.join(sorted(missing))}")
    require(not value.keys() - set(required + optional),
            f"Unsupported field. Allowed fields: {', '.join(required + optional)}")


def identifier(value: Any, name: str = "id") -> str:
    try:
        cleaned = validate_safe_id(value, name)
    except ValidationError:
        raise ValidationError(f"Invalid {name}. Use a safe identifier without whitespace or slashes") from None
    require(cleaned == value, f"Unexpected whitespace in {name}")
    return cleaned


def validate_model(harness: str, model: Any) -> None:
    # agy accepts display names such as "Orchestrator (Neon)" as one
    # --model argument. Registry keys and path components remain slugs.
    if harness == "agy" and isinstance(model, str) and len(model) <= 128:
        word = r"[A-Za-z0-9][A-Za-z0-9._-]*"
        if ".." not in model and re.fullmatch(rf"{word}(?: {word})*(?: \({word}(?: {word})*\))?", model):
            return
    identifier(model, "model")


def identifiers(values: Any, name: str) -> None:
    require(isinstance(values, list), f"{name} must be a list")
    for key in values:
        identifier(key, name)
    require(len(values) == len(set(values)), f"Duplicate {name}")


def choices(values: Any, name: str, allowed: tuple) -> None:
    require(isinstance(values, list) and values and all(v in allowed for v in values)
            and len(values) == len(set(values)), f"Specify distinct {name} from {allowed}")


def integer(value: Any, name: str, minimum: int = 0) -> None:
    require(type(value) is int and minimum <= value <= 2**63 - 1,
            f"{name} must be an integer >= {minimum} within SQLite range")


def number(value: Any, name: str, maximum: float = 1) -> None:
    require(type(value) in (int, float) and 0 <= value <= maximum,
            f"{name} must be a number between 0 and {maximum}")


def timestamp(value: Any) -> datetime:
    require(isinstance(value, str) and "T" in value, "Expected an ISO timestamp")
    try:
        instant = datetime.fromisoformat(value.removesuffix("Z") + ("+00:00" if value.endswith("Z") else ""))
    except ValueError as exc:
        raise ValidationError("Invalid ISO timestamp") from exc
    require(instant.tzinfo is not None, "Timestamp must include a UTC offset")
    return instant


def tools(value: Any, *, required: bool = False) -> None:
    fields(value, (), TOOLS)
    levels = ENFORCEMENT[1:] if required else ENFORCEMENT
    require(all(level in levels for level in value.values()), f"Tool levels must be in {levels}")


def _reject_secrets(value: Any) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            require(isinstance(key, str) and not _SECRET.search(key), "Secret-like fields are forbidden")
            _reject_secrets(item)
    elif isinstance(value, list):
        for item in value:
            _reject_secrets(item)


def _reject_secret_text(value: str, field_name: str) -> None:
    """Reject obvious credential material in free-form text without banning security vocabulary."""
    require(
        _SECRET_TEXT_ASSIGNMENT.search(value) is None
        and _SECRET_TEXT_LITERAL.search(value) is None
        and _BEARER_TOKEN.search(value) is None
        and _PRIVATE_KEY_MARKER.search(value) is None
        and _URL_USERINFO_SECRET.search(value) is None,
        f"{field_name} must not contain credential assignments, bearer tokens, embedded URL credentials, or private-key markers",
    )


def _reject_secret_argv(argv: list[str]) -> None:
    for flag, value in zip(argv, argv[1:]):
        if _SECRET_FLAG.fullmatch(flag):
            _reject_secret_text(f"{flag}={value}", "check_spec.argv")


def _reject_secret_values(value: Any, field_name: str = "value") -> None:
    """Recursively reject secret-like keys and credential-like free-text values."""
    if isinstance(value, dict):
        for key, item in value.items():
            require(isinstance(key, str) and not _SECRET.search(key), "Secret-like fields are forbidden")
            _reject_secret_values(item, f"{field_name}.{key}")
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            _reject_secret_values(item, f"{field_name}[{idx}]")
    elif isinstance(value, str):
        _reject_secret_text(value, field_name)


def validate_entity(kind: str, item: dict) -> None:
    _reject_secrets(item)
    if kind == "pool":
        fields(item, ("id", "max_lanes"), ("per_wave_cap", "scarcity", "reserve_floor", "account_plan"))
        integer(item["max_lanes"], "max_lanes", 1)
        cap = item.get("per_wave_cap")
        if cap is not None:
            integer(cap, "per_wave_cap", 1)
        validate_pool_policy(item.get("scarcity", "low"), item.get("reserve_floor", 0), cap)
        if item.get("account_plan") is not None:
            identifier(item["account_plan"], "account_plan")
    elif kind == "profile":
        fields(item, ("id", "harness", "model", "family", "dims", "priors"))
        for key in ("harness", "family"):
            identifier(item[key], key)
        validate_model(item["harness"], item["model"])
        identifiers(item["dims"], "dims")
        require(item["dims"] and set(item["dims"]) <= set(DIMS), f"Expected dimensions from {DIMS}")
        fields(item["priors"], tuple(item["dims"]))
        for prior in item["priors"].values():
            fields(prior, ("score", "source", "timestamp", "confidence"))
            number(prior["score"], "prior score", 5)
            number(prior["confidence"], "confidence")
            identifier(prior["source"], "source")
            timestamp(prior["timestamp"])
    elif kind == "node":
        fields(item, ("id", "host", "harness", "permission", "tools", "headless_ok", "sensitivity"))
        for key in ("host", "harness"):
            identifier(item[key], key)
        require(item["permission"] in ACCESS, f"Expected permission in {ACCESS}")
        require(item["sensitivity"] in SENSITIVITY, f"Expected sensitivity in {SENSITIVITY}")
        require(type(item["headless_ok"]) is bool, "headless_ok must be boolean")
        tools(item["tools"])
    elif kind == "unit":
        fields(item, ("id", "profile_id", "node_id", "pool_id", "principal_id"),
               ("task_families", "require_all", "effort_tiers", "require_delivery", "author_paths", "risks"))
        for key in ("profile_id", "node_id", "pool_id", "principal_id"):
            identifier(item[key], key)
        for key in ("task_families", "require_all", "effort_tiers"):
            if key in item:
                identifiers(item[key], key)
                require(item[key], f"{key} cannot be empty")
        require(type(item.get("require_delivery", False)) is bool, "require_delivery must be boolean")
        if "author_paths" in item:
            choices(item["author_paths"], "author paths", (DIRECT, PATCH))
        if "risks" in item:
            choices(item["risks"], "risks", ("low", "normal", "high"))
    else:
        raise ValidationError("Invalid entity kind")
    identifier(item["id"])


def validate_site(site: dict) -> dict[str, dict]:
    """Return ID indexes without changing the caller's site data."""
    _reject_secrets(site)
    fields(site, tuple(COLLECTION.values()), ("profile",))
    if "profile" in site:
        identifier(site["profile"], "profile")
    index = {}
    for kind, key in COLLECTION.items():
        items = site[key]
        if kind == "pool":
            require(isinstance(items, dict), "quota_pools must map IDs to settings")
            pools = []
            for pool_id, settings in items.items():
                require(isinstance(settings, dict) and "id" not in settings, "Invalid pool settings")
                pools.append(dict(settings, id=pool_id))
            items = pools
        require(isinstance(items, list), f"{key} must be a list")
        indexed = {}
        for item in items:
            validate_entity(kind, item)
            require(item["id"] not in indexed, f"Duplicate {kind} ID")
            indexed[item["id"]] = item
        index[kind] = indexed
    for unit in index["unit"].values():
        for kind in ("profile", "node", "pool"):
            require(unit[kind + "_id"] in index[kind], f"Unknown {kind} referenced by unit")
        require(index["profile"][unit["profile_id"]]["harness"] == index["node"][unit["node_id"]]["harness"],
                "Unit profile and node harness must agree")
    return index


def valid_cli_version(version: Any) -> bool:
    return (isinstance(version, str) and len(version) <= _MAX_VERSION_LENGTH
            and not _SECRET.search(version) and _VERSION.fullmatch(version) is not None)


def effective_node(node: dict, report: dict, measured: dict) -> dict:
    """L0 supplies readiness only. Separately measured tools default to denied."""
    fields(measured, (), ("permission", "tools"))
    permission = measured.get("permission", "none")
    require(permission in ACCESS, "Invalid measured permission")
    observed = measured.get("tools", {})
    tools(observed)
    version = report.get("version")
    require(version is None or valid_cli_version(version), "Invalid preflight version")
    ready = bool(node["headless_ok"] and report.get("binary_found") is True
                 and report.get("headless_supported") is True and version)
    return {
        "ready": ready, "version": version,
        "permission": min(node["permission"], permission, key=ACCESS.index) if ready else "none",
        "tools": {
            key: min(node["tools"].get(key, "denied"), observed.get(key, "denied"),
                     key=ENFORCEMENT.index) if ready else "denied"
            for key in TOOLS
        },
    }


def effective_nodes(index: dict, reports: dict, measurements: dict) -> dict:
    fields(reports, (), tuple(index["node"]))
    fields(measurements, (), tuple(index["node"]))
    result = {}
    for key, node in sorted(index["node"].items()):
        report = reports.get(key, {})
        fields(report, (), ("binary_found", "version", "headless_supported"))
        for flag in ("binary_found", "headless_supported"):
            require(report.get(flag) is None or type(report[flag]) is bool, "Invalid preflight flag")
        result[key] = effective_node(node, report, measurements.get(key, {}))
    return result
