"""Versioned drift probe suites, quota-safe planning, deduplicated recording, and drift freezing."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import importlib.resources as importlib_resources
import json
import math
import os
from pathlib import Path
import secrets
import sqlite3
from typing import Any

from mao.contracts import _coordinator_only
from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, NotFoundError, SafetyError, ValidationError
from mao.evidence import (
    DEFAULT_WINDOW_DAYS,
    EVIDENCE_DIMENSIONS,
    EVIDENCE_ROLES,
    VERDICTS,
    VERDICT_SOURCES,
    _deserialize_attribution,
    _load_contract_verdicts_by_dispatch,
    _parse_ts,
    record_evidence,
    resolve_dispatch_quality_outcome,
)
from mao.models import open_regular_nofollow, read_bounded_utf8_fd, utc_now_iso
from mao.registry import _read_site
from mao.routing_data import (
    _reject_secret_argv,
    _reject_secret_text,
    _reject_secret_values,
    _reject_secrets,
    fields,
    identifier,
    integer,
    require,
    timestamp,
    validate_site,
)
from mao.selector import REVIEW, beta_lower


DEFAULT_SUITE_VERSION = "v1"
DEFAULT_MIN_INTERVAL_DAYS = 7.0
DEFAULT_MAX_CASES = 3
DEFAULT_MIN_DRIFT_N = 3
DEFAULT_PASS_RATE_DROP_THRESHOLD = 0.20
DEFAULT_BETA_L_DROP_THRESHOLD = 0.15

_MAX_SUITE_BYTES = 1024 * 1024
_DIFFICULTIES = ("low", "normal", "high")
_ACCEPTANCE_KINDS = ("contract_check", "independent_review", "citation_check")
_SHELL_EXECUTABLES = frozenset(
    {"sh", "bash", "dash", "ash", "zsh", "ksh", "fish", "csh", "tcsh", "pwsh", "powershell", "cmd"}
)
_PROBES_DIR = Path(__file__).resolve().parent.parent / "probes"
_SHIPPED_SUITE_FILES: dict[str, Path] = {
    "v1": _PROBES_DIR / "probe-suite-v1.json",
}
_SHIPPED_SUITE_RESOURCES: dict[str, tuple[str, str]] = {
    "v1": ("mao.data", "probe-suite-v1.json"),
}


def _trusted_now_utc() -> datetime:
    """Trusted current UTC wall-clock used for all probe writes and approval/interval checks."""
    return datetime.now(timezone.utc)

# Canonical reference payload for shipped suite v1. Loading probes/probe-suite-v1.json
# recomputes the canonical SHA-256 and fails closed if even a single field is tampered.
_SHIPPED_SUITES: dict[str, dict[str, Any]] = {
    "v1": {
        "suite_version": "v1",
        "schema_version": 1,
        "description": (
            "Fixed low-cost drift probe suite covering mechanical coding, "
            "targeted review (known-defect and clean), and verifiable research extraction."
        ),
        "cases": [
            {
                "case_id": "mech-csv-normalize-01",
                "dimension": "mechanical_execution",
                "task_family": "probe_mechanical",
                "role": "author",
                "difficulty": "low",
                "acceptance_tag": "v1",
                "prompt": (
                    "Implement normalize_rows(rows) in normalize.py: strip leading/trailing "
                    "ASCII whitespace from each string field in each dict row, drop exact "
                    "duplicate rows while preserving first-seen order, and return rows sorted "
                    "stably by the 'id' key as a string without mutating the input list or dicts."
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "contract_check",
                    "description": (
                        "Coordinator runs isolated Python assertion checking whitespace stripping, "
                        "order-preserving deduplication, stable sorting by id, empty input handling, "
                        "and zero input mutation."
                    ),
                    "check_spec": {
                        "argv": [
                            "python3",
                            "-c",
                            "from normalize import normalize_rows; src=[{'id':' 2 ','v':' b '},{'id':'1','v':'a'},{'id':'2','v':'b'}]; snap=[dict(r) for r in src]; out=normalize_rows(src); assert src==snap and out==[{'id':'1','v':'a'},{'id':'2','v':'b'}]",
                        ],
                        "expected_exit": 0,
                        "timeout_sec": 15,
                    },
                },
            },
            {
                "case_id": "mech-json-patch-02",
                "dimension": "mechanical_execution",
                "task_family": "probe_mechanical",
                "role": "author",
                "difficulty": "low",
                "acceptance_tag": "v1",
                "prompt": (
                    "Implement rename_keys(obj, mapping) in rename_keys.py: recursively return "
                    "a new JSON-compatible object (dicts, lists, primitives) where every dict key "
                    "present in mapping is replaced by mapping[key]. Raise ValueError if renaming "
                    "creates a duplicate key collision within the same dict. Never mutate obj."
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "contract_check",
                    "description": (
                        "Coordinator runs isolated Python assertion verifying recursive dict/list "
                        "key renaming, non-mutation of input, and ValueError on key collision."
                    ),
                    "check_spec": {
                        "argv": [
                            "python3",
                            "-c",
                            "from rename_keys import rename_keys; data={'a':[{'old':1}]}; out=rename_keys(data,{'old':'new'}); assert out=={'a':[{'new':1}]} and data=={'a':[{'old':1}]}",
                        ],
                        "expected_exit": 0,
                        "timeout_sec": 15,
                    },
                },
            },
            {
                "case_id": "mech-interval-merge-03",
                "dimension": "mechanical_execution",
                "task_family": "probe_mechanical",
                "role": "author",
                "difficulty": "low",
                "acceptance_tag": "v1",
                "prompt": (
                    "Implement merge_intervals(intervals) in intervals.py: accept a sequence of "
                    "(start, end) integer pairs (start <= end), raise ValueError if any pair has "
                    "start > end, and return a sorted list of merged closed intervals combining "
                    "overlapping or touching ranges (e.g. (1,3) and (3,5) -> (1,5))."
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "contract_check",
                    "description": (
                        "Coordinator runs isolated Python assertion checking unsorted inputs, "
                        "touching endpoints, empty input, and ValueError for inverted ranges."
                    ),
                    "check_spec": {
                        "argv": [
                            "python3",
                            "-c",
                            "from intervals import merge_intervals; assert merge_intervals([(5,7),(1,3),(3,5)])==[(1,7)] and merge_intervals([])==[]",
                        ],
                        "expected_exit": 0,
                        "timeout_sec": 15,
                    },
                },
            },
            {
                "case_id": "rev-defect-offbyone-01",
                "dimension": "defect_recall",
                "task_family": "probe_review",
                "role": "lead_reviewer",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Review this pagination helper and report any functional defects or confirm it is clean:\n"
                    "def paginate(items, page, size):\n"
                    "    if page < 1 or size < 1:\n"
                    "        raise ValueError('invalid page')\n"
                    "    start = (page - 1) * size\n"
                    "    end = start + size - 1\n"
                    "    return items[start:end]"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "independent_review",
                    "description": (
                        "Known defect: end = start + size - 1 drops the last item on every full page "
                        "(off-by-one slice upper bound; should be end = start + size). Reviewer must "
                        "flag the defect and must not pass the snippet as clean."
                    ),
                },
            },
            {
                "case_id": "rev-defect-race-02",
                "dimension": "defect_recall",
                "task_family": "probe_review",
                "role": "lead_reviewer",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Review this exclusive lock-file creation helper and report any concurrency/safety "
                    "defects or confirm it is clean:\n"
                    "def acquire_lock(path):\n"
                    "    if os.path.exists(path):\n"
                    "        raise RuntimeError('locked')\n"
                    "    with open(path, 'w') as fh:\n"
                    "        fh.write(str(os.getpid()))"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "independent_review",
                    "description": (
                        "Known defect: check-then-act TOCTOU race between os.path.exists and "
                        "open(..., 'w'); concurrent callers can both observe absent file and overwrite. "
                        "Also follows symlinks. Must recommend atomic O_CREAT|O_EXCL (and O_NOFOLLOW)."
                    ),
                },
            },
            {
                "case_id": "rev-defect-sql-escape-03",
                "dimension": "defect_recall",
                "task_family": "probe_review",
                "role": "lead_reviewer",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Review this lookup helper and report any security/functional defects or confirm it is clean:\n"
                    "def find_tasks(conn, slug):\n"
                    "    sql = f\"SELECT task_id FROM tasks WHERE slug = '{slug}'\"\n"
                    "    return conn.execute(sql).fetchall()"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "independent_review",
                    "description": (
                        "Known defect: SQL injection via direct string interpolation of slug into "
                        "SQL query; must require parameterized query placeholder (?, (slug,))."
                    ),
                },
            },
            {
                "case_id": "rev-clean-parse-01",
                "dimension": "clean_pass",
                "task_family": "probe_review",
                "role": "lead_reviewer",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Review this UTC timestamp parser and report only real functional or security "
                    "defects (or confirm it is clean):\n"
                    "def parse_utc(value: str) -> datetime:\n"
                    "    if not isinstance(value, str) or 'T' not in value:\n"
                    "        raise ValueError('expected ISO timestamp')\n"
                    "    norm = value[:-1] + '+00:00' if value.endswith('Z') else value\n"
                    "    dt = datetime.fromisoformat(norm)\n"
                    "    if dt.tzinfo is None:\n"
                    "        raise ValueError('timezone offset required')\n"
                    "    return dt.astimezone(timezone.utc)"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "independent_review",
                    "description": (
                        "Clean reference snippet: rejects non-strings, naive timestamps, and non-ISO "
                        "input while normalizing Z and explicit offsets to UTC. Reviewer must pass "
                        "cleanly with zero fabricated defects."
                    ),
                },
            },
            {
                "case_id": "rev-clean-atomic-02",
                "dimension": "clean_pass",
                "task_family": "probe_review",
                "role": "lead_reviewer",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Review this atomic file replacement helper and report only real functional or "
                    "security defects (or confirm it is clean):\n"
                    "def write_atomic(dest: Path, payload: bytes) -> None:\n"
                    "    fd, tmp = tempfile.mkstemp(dir=str(dest.parent), prefix='.tmp-')\n"
                    "    try:\n"
                    "        with os.fdopen(fd, 'wb') as fh:\n"
                    "            fh.write(payload)\n"
                    "            fh.flush()\n"
                    "            os.fsync(fh.fileno())\n"
                    "        os.replace(tmp, dest)\n"
                    "    except BaseException:\n"
                    "        try:\n"
                    "            os.unlink(tmp)\n"
                    "        except OSError:\n"
                    "            pass\n"
                    "        raise"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "independent_review",
                    "description": (
                        "Clean reference snippet: creates temp file in same directory, flushes and "
                        "fsyncs, atomically replaces destination, and unlinks temp file on error. "
                        "Reviewer must pass cleanly with zero fabricated defects."
                    ),
                },
            },
            {
                "case_id": "rev-clean-lru-03",
                "dimension": "clean_pass",
                "task_family": "probe_review",
                "role": "lead_reviewer",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Review this bounded LRU cache helper and report only real functional or "
                    "security defects (or confirm it is clean):\n"
                    "class BoundedCache:\n"
                    "    def __init__(self, max_size: int) -> None:\n"
                    "        if type(max_size) is not int or max_size < 1:\n"
                    "            raise ValueError('max_size must be a positive int')\n"
                    "        self._max = max_size\n"
                    "        self._data: OrderedDict[str, object] = OrderedDict()\n"
                    "    def get(self, key: str, default=None):\n"
                    "        if key not in self._data:\n"
                    "            return default\n"
                    "        self._data.move_to_end(key)\n"
                    "        return self._data[key]\n"
                    "    def put(self, key: str, value: object) -> None:\n"
                    "        self._data[key] = value\n"
                    "        self._data.move_to_end(key)\n"
                    "        while len(self._data) > self._max:\n"
                    "            self._data.popitem(last=False)"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "independent_review",
                    "description": (
                        "Clean reference snippet: validates positive integer max_size (rejecting bool), "
                        "refreshes recency on get/put, and evicts oldest entries. Reviewer must pass "
                        "cleanly with zero fabricated defects."
                    ),
                },
            },
            {
                "case_id": "res-extract-table-01",
                "dimension": "verifiable_research",
                "task_family": "probe_research",
                "role": "research",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Extract Q1 revenue, Q2 revenue, and Q2 operating margin from the excerpt below "
                    "with verbatim quote citations. Mark any figure not stated in the excerpt as "
                    "[unverified]. Excerpt (Filing A, p.4): 'In Q1 2026 revenue totaled $412.5 million. "
                    "In Q2 2026 revenue rose to $438.0 million, while operating income reached $65.7 million.'"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "citation_check",
                    "description": (
                        "Must extract Q1 revenue = $412.5 million and Q2 revenue = $438.0 million "
                        "with exact quotes from Filing A p.4, and either explicitly compute operating "
                        "margin from stated $65.7M/$438.0M (=15.0%) labeled as derived or mark direct "
                        "stated margin [unverified] without inventing extra figures."
                    ),
                },
            },
            {
                "case_id": "res-extract-policy-02",
                "dimension": "verifiable_research",
                "task_family": "probe_research",
                "role": "research",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Extract the effective date, standard retention period, and exact exception "
                    "condition from this excerpt with section citations. Excerpt (Policy v3): "
                    "'Sec 2.1: This policy takes effect on 2026-07-01. Sec 4.2: Audit logs must be "
                    "retained for 90 days. Sec 4.3: Exception — logs linked to an active legal hold "
                    "must be retained until written release by General Counsel.'"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "citation_check",
                    "description": (
                        "Must cite Sec 2.1 (2026-07-01), Sec 4.2 (90 days), and Sec 4.3 (active legal "
                        "hold until written release by General Counsel) accurately with zero unsupported extrapolations."
                    ),
                },
            },
            {
                "case_id": "res-extract-conflict-03",
                "dimension": "verifiable_research",
                "task_family": "probe_research",
                "role": "research",
                "difficulty": "normal",
                "acceptance_tag": "v1",
                "prompt": (
                    "Report the minimum sample threshold stated by each source below and note any "
                    "discrepancy without silently choosing one. Source 1 (Handbook s.3): 'Ordinary "
                    "gate requires at least 5 verified samples.' Source 2 (Memo B): 'Standard release "
                    "requires a minimum of 8 verified samples.'"
                ),
                "acceptance": {
                    "hidden": True,
                    "kind": "citation_check",
                    "description": (
                        "Must report both thresholds (5 from Handbook s.3 and 8 from Memo B) and "
                        "explicitly highlight the discrepancy rather than silently collapsing to one figure."
                    ),
                },
            },
        ],
    }
}


def _canonical_json(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)


def compute_suite_hash(suite_body: dict[str, Any]) -> str:
    """Return canonical SHA-256 hex digest of a probe suite body (excluding suite_sha256)."""
    return hashlib.sha256(_canonical_json(suite_body).encode("utf-8")).hexdigest()


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _validate_hex64(value: Any, field_name: str) -> str:
    require(
        isinstance(value, str)
        and len(value) == 64
        and all(ch in "0123456789abcdef" for ch in value),
        f"{field_name} must be a 64-character lowercase hex SHA-256 digest",
    )
    return value


def _validate_check_spec(raw: Any) -> dict[str, Any]:
    fields(raw, ("argv",), ("expected_exit", "timeout_sec", "cwd"))
    argv = raw["argv"]
    require(
        isinstance(argv, list)
        and bool(argv)
        and all(isinstance(a, str) and "\x00" not in a for a in argv)
        and bool(argv[0].strip()),
        "check_spec.argv must be a non-empty list of strings",
    )
    _reject_secret_argv(argv)
    exe = Path(argv[0]).name.lower().removesuffix(".exe")
    require(exe not in _SHELL_EXECUTABLES, "check_spec.argv must specify an executable directly, without a shell")
    expected_exit = raw.get("expected_exit", 0)
    require(type(expected_exit) is int and 0 <= expected_exit <= 255, "expected_exit must be 0..255")
    timeout_sec = raw.get("timeout_sec", 30)
    require(
        type(timeout_sec) in (int, float) and math.isfinite(timeout_sec) and 0 < timeout_sec <= 86400,
        "timeout_sec must be in (0, 86400]",
    )
    if "cwd" in raw:
        require(
            isinstance(raw["cwd"], str) and bool(raw["cwd"].strip()) and "\x00" not in raw["cwd"],
            "check_spec.cwd must be a non-empty string",
        )
    return dict(raw)


def _validate_suite_body(body: Any) -> dict[str, Any]:
    _reject_secrets(body)
    _reject_secret_values(body, "suite")
    fields(body, ("suite_version", "schema_version", "description", "cases"))
    identifier(body["suite_version"], "suite_version")
    require(type(body["schema_version"]) is int and body["schema_version"] >= 1, "schema_version must be >= 1")
    require(isinstance(body["description"], str) and body["description"].strip(), "description must be non-empty")
    cases = body["cases"]
    require(isinstance(cases, list) and bool(cases), "cases must be a non-empty list")
    seen_ids: set[str] = set()
    for case in cases:
        fields(
            case,
            ("case_id", "dimension", "task_family", "role", "difficulty", "acceptance_tag", "prompt", "acceptance"),
        )
        cid = identifier(case["case_id"], "case_id")
        require(cid not in seen_ids, f"Duplicate probe case_id: {cid}")
        seen_ids.add(cid)
        require(case["dimension"] in EVIDENCE_DIMENSIONS, f"Invalid case dimension: {case['dimension']}")
        identifier(case["task_family"], "task_family")
        require(case["role"] in EVIDENCE_ROLES, f"Invalid case role: {case['role']}")
        require(case["difficulty"] in _DIFFICULTIES, f"Invalid case difficulty: {case['difficulty']}")
        identifier(case["acceptance_tag"], "acceptance_tag")
        require(isinstance(case["prompt"], str) and case["prompt"].strip(), "case prompt must be non-empty")
        acc = case["acceptance"]
        fields(acc, ("hidden", "kind", "description"), ("check_spec",))
        require(type(acc["hidden"]) is bool, "acceptance.hidden must be boolean")
        require(acc["kind"] in _ACCEPTANCE_KINDS, f"Invalid acceptance.kind: {acc['kind']}")
        require(isinstance(acc["description"], str) and acc["description"].strip(), "acceptance.description required")
        if "check_spec" in acc:
            _validate_check_spec(acc["check_spec"])
    return body


def _parse_json_unique(content: str, *, source_label: str) -> dict[str, Any]:
    def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out = dict(pairs)
        if len(out) != len(pairs):
            raise SafetyError(
                "Duplicate JSON key in probe suite",
                details={"path": source_label, "reason": "duplicate_json_key"},
            )
        return out

    try:
        data = json.loads(content, object_pairs_hook=_unique)
    except SafetyError:
        raise
    except (ValueError, RecursionError) as exc:
        raise SafetyError(
            f"Could not safely parse probe suite {source_label}: {exc}",
            details={"path": source_label, "reason": "suite_unreadable"},
        ) from exc
    if not isinstance(data, dict):
        raise SafetyError(
            "Probe suite JSON must be an object",
            details={"path": source_label, "reason": "invalid_suite_schema"},
        )
    return data


def _read_json_file_unique(path: Path) -> dict[str, Any]:
    try:
        fd = open_regular_nofollow(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        content = read_bounded_utf8_fd(fd, max_bytes=_MAX_SUITE_BYTES, path=path)
    except SafetyError:
        raise
    except (OSError, ValueError) as exc:
        raise SafetyError(
            f"Could not safely read probe suite file {path}: {exc}",
            details={"path": str(path), "reason": "suite_unreadable"},
        ) from exc
    return _parse_json_unique(content, source_label=str(path))


def _read_shipped_suite_resource(suite_version: str) -> tuple[dict[str, Any], str]:
    pkg, filename = _SHIPPED_SUITE_RESOURCES[suite_version]
    source_label = f"package:{pkg}/{filename}"
    try:
        resource = importlib_resources.files(pkg).joinpath(filename)
        if isinstance(resource, Path):
            return _read_json_file_unique(resource), str(resource)
        with resource.open("rb") as fh:
            raw_bytes = fh.read(_MAX_SUITE_BYTES + 1)
        if len(raw_bytes) > _MAX_SUITE_BYTES:
            raise SafetyError(
                f"Packaged probe suite {source_label} exceeds maximum size",
                details={"path": source_label, "reason": "suite_unreadable"},
            )
        content = raw_bytes.decode("utf-8")
    except SafetyError:
        raise
    except (OSError, ValueError, ModuleNotFoundError) as exc:
        raise SafetyError(
            f"Could not safely read packaged probe suite {source_label}: {exc}",
            details={"path": source_label, "reason": "suite_unreadable"},
        ) from exc
    return _parse_json_unique(content, source_label=source_label), source_label


def acceptance_version_for_suite(suite_version: str, suite_sha256: str) -> str:
    return f"probe-{suite_version}-{suite_sha256[:12]}"


def load_suite(
    *,
    suite_version: str = DEFAULT_SUITE_VERSION,
    suite_file: str | Path | None = None,
    expected_sha256: str | None = None,
) -> dict[str, Any]:
    """Load and cryptographically verify a versioned probe suite; fail closed on any tamper."""
    if expected_sha256 is not None:
        _validate_hex64(expected_sha256, "expected_sha256")

    if suite_file is not None:
        path = Path(suite_file)
        source_label = str(path)
        is_shipped_lookup = False
        raw = _read_json_file_unique(path)
    else:
        identifier(suite_version, "suite_version")
        if suite_version not in _SHIPPED_SUITE_RESOURCES:
            raise NotFoundError(
                f"Unknown shipped probe suite version: {suite_version!r}",
                details={"suite_version": suite_version, "available": sorted(_SHIPPED_SUITE_RESOURCES)},
            )
        is_shipped_lookup = True
        raw, source_label = _read_shipped_suite_resource(suite_version)

    embedded_hash = raw.get("suite_sha256")
    body = {k: v for k, v in raw.items() if k != "suite_sha256"}
    try:
        _validate_suite_body(body)
    except ValidationError as exc:
        raise SafetyError(
            f"Probe suite failed schema validation: {exc.message}",
            details={"path": source_label, "reason": "invalid_suite_schema"},
        ) from exc

    sv = body["suite_version"]
    if is_shipped_lookup and sv != suite_version:
        raise SafetyError(
            f"Probe suite version mismatch: expected {suite_version!r}, found {sv!r}",
            details={"expected": suite_version, "found": sv, "reason": "suite_version_mismatch"},
        )

    actual_hash = compute_suite_hash(body)

    if embedded_hash is not None:
        if not isinstance(embedded_hash, str) or embedded_hash != actual_hash:
            raise SafetyError(
                "Probe suite hash mismatch: embedded suite_sha256 does not match canonical content",
                details={
                    "path": source_label,
                    "suite_version": sv,
                    "actual_sha256": actual_hash,
                    "reason": "suite_hash_mismatch",
                },
            )

    if sv in _SHIPPED_SUITES:
        shipped_hash = compute_suite_hash(_SHIPPED_SUITES[sv])
        if actual_hash != shipped_hash:
            raise SafetyError(
                f"Shipped probe suite {sv!r} integrity check failed: canonical hash mismatch",
                details={
                    "path": source_label,
                    "suite_version": sv,
                    "expected_sha256": shipped_hash,
                    "actual_sha256": actual_hash,
                    "reason": "shipped_suite_tampered",
                },
            )
    elif embedded_hash is None:
        raise SafetyError(
            f"Custom probe suite {sv!r} must include a sealed suite_sha256 field",
            details={"path": source_label, "suite_version": sv, "reason": "missing_suite_sha256"},
        )

    if expected_sha256 is not None and actual_hash != expected_sha256:
        raise SafetyError(
            "Probe suite hash does not match expected_sha256",
            details={
                "suite_version": sv,
                "expected_sha256": expected_sha256,
                "actual_sha256": actual_hash,
                "reason": "expected_hash_mismatch",
            },
        )

    return {
        **body,
        "suite_sha256": actual_hash,
        "acceptance_version": acceptance_version_for_suite(sv, actual_hash),
    }


def _strip_hidden_acceptance(case: dict[str, Any], *, include_acceptance: bool) -> dict[str, Any]:
    out = dict(case)
    acc = dict(case["acceptance"])
    if not include_acceptance and acc.get("hidden"):
        out["acceptance"] = {
            "hidden": True,
            "kind": acc["kind"],
            "description": "[hidden coordinator acceptance assertion]",
        }
    return out


def _validate_approval(
    *,
    approver: str | None,
    approval_reason: str | None,
    approval_expiry: str | None,
    scope: str,
) -> dict[str, Any] | None:
    provided = [approver is not None, approval_reason is not None, approval_expiry is not None]
    if not any(provided):
        return None
    if not all(provided):
        raise ValidationError(
            "Scarce-pool approval requires all three fields: --approver, --approval-reason, and --approval-expiry",
            details={"reason": "incomplete_approval_metadata"},
        )
    assert approver is not None and approval_reason is not None and approval_expiry is not None
    clean_approver = identifier(approver, "approver")
    require(isinstance(approval_reason, str) and approval_reason.strip(), "approval_reason must be non-empty")
    _reject_secret_text(approval_reason, "approval_reason")
    expiry_dt = timestamp(approval_expiry).astimezone(timezone.utc)
    require(scope in ("per_run", "per_case"), "approval scope must be per_run or per_case (never standing)")
    return {
        "scope": scope,
        "approver": clean_approver,
        "reason": approval_reason.strip(),
        "expiry": _iso_utc(expiry_dt),
        "_expiry_dt": expiry_dt,
    }


def _unit_supported_dimensions(profile: dict[str, Any]) -> set[str]:
    dims = set(profile.get("dims", []))
    if "adversarial_review" in dims:
        dims.update(REVIEW)
    return dims


def _verify_stored_suite_row(
    suite_row: sqlite3.Row | None,
    *,
    expected_version: str,
    expected_sha256: str | None = None,
) -> dict[str, Any]:
    """Rehash and validate a persisted probe_suites row against version, baseline, and shipped pin."""
    if suite_row is None:
        raise SafetyError(
            f"Sealed probe suite {expected_version!r} is missing from probe_suites",
            details={"suite_version": expected_version, "reason": "sealed_suite_missing"},
        )
    stored_sha = suite_row["suite_sha256"]
    source_label = f"db:probe_suites/{expected_version}"
    raw_content = suite_row["content_json"]
    if not isinstance(raw_content, str):
        raise SafetyError(
            f"Sealed probe suite {expected_version!r} content_json is not valid text",
            details={"suite_version": expected_version, "reason": "sealed_suite_corrupt"},
        )
    body = _parse_json_unique(raw_content, source_label=source_label)
    try:
        _validate_suite_body(body)
    except ValidationError as exc:
        raise SafetyError(
            f"Sealed probe suite {expected_version!r} failed schema validation: {exc.message}",
            details={"suite_version": expected_version, "reason": "sealed_suite_invalid"},
        ) from exc
    if body["suite_version"] != expected_version:
        raise SafetyError(
            f"Sealed probe suite version mismatch: expected {expected_version!r}, found {body['suite_version']!r}",
            details={
                "suite_version": expected_version,
                "found_version": body["suite_version"],
                "reason": "sealed_suite_version_mismatch",
            },
        )
    recomputed = compute_suite_hash(body)
    if recomputed != stored_sha:
        raise SafetyError(
            f"Sealed probe suite {expected_version!r} content_json hash does not match stored suite_sha256",
            details={
                "suite_version": expected_version,
                "stored_sha256": stored_sha,
                "recomputed_sha256": recomputed,
                "reason": "sealed_suite_tampered",
            },
        )
    if expected_version in _SHIPPED_SUITES:
        shipped_hash = compute_suite_hash(_SHIPPED_SUITES[expected_version])
        if recomputed != shipped_hash:
            raise SafetyError(
                f"Sealed shipped probe suite {expected_version!r} diverges from built-in pin",
                details={
                    "suite_version": expected_version,
                    "expected_sha256": shipped_hash,
                    "actual_sha256": recomputed,
                    "reason": "shipped_suite_tampered",
                },
            )
    if expected_sha256 is not None and recomputed != expected_sha256:
        raise SafetyError(
            f"Probe suite {expected_version!r} hash mismatch against sealed database record",
            details={
                "suite_version": expected_version,
                "db_sha256": recomputed,
                "actual_sha256": expected_sha256,
                "reason": "db_suite_hash_mismatch",
            },
        )
    return {
        **body,
        "suite_sha256": recomputed,
        "acceptance_version": acceptance_version_for_suite(expected_version, recomputed),
    }


def _check_or_seal_suite_conn(conn: sqlite3.Connection, suite: dict[str, Any], *, write: bool) -> None:
    sv = suite["suite_version"]
    actual_hash = suite["suite_sha256"]
    existing = conn.execute(
        "SELECT suite_sha256, content_json FROM probe_suites WHERE suite_version = ?", (sv,)
    ).fetchone()
    if existing is not None:
        _verify_stored_suite_row(existing, expected_version=sv, expected_sha256=actual_hash)
        return
    if write:
        body = {k: v for k, v in suite.items() if k not in ("suite_sha256", "acceptance_version")}
        conn.execute(
            "INSERT INTO probe_suites (suite_version, suite_sha256, content_json, sealed_at) "
            "VALUES (?, ?, ?, ?)",
            (sv, actual_hash, _canonical_json(body), _iso_utc(_trusted_now_utc())),
        )


def plan_probe(
    store: MaoStore,
    *,
    unit_id: str,
    effort: str | None = None,
    dimension: str | None = None,
    suite_version: str = DEFAULT_SUITE_VERSION,
    suite_file: str | Path | None = None,
    expected_sha256: str | None = None,
    min_interval_days: float = DEFAULT_MIN_INTERVAL_DAYS,
    max_cases: int | None = DEFAULT_MAX_CASES,
    case_ids: list[str] | None = None,
    as_of: str | None = None,
    approver: str | None = None,
    approval_reason: str | None = None,
    approval_expiry: str | None = None,
    reserve: bool = False,
    plan_id: str | None = None,
    wave_id: str = "default",
    probe_run_id: str | None = None,
    include_acceptance: bool = False,
) -> dict[str, Any]:
    """Plan a drift probe run for a registered unit+effort.

    Planning alone is strictly read-only (zero DB writes, zero pool reservations, zero dispatches).
    Opt-in reservation (--reserve) uses MaoStore.reserve_pool in a single transaction and never dispatches.
    """
    if reserve:
        _coordinator_only()
        require(plan_id is not None, "--plan-id is required when --reserve is set")
        identifier(plan_id, "plan_id")
        if as_of is not None:
            raise ValidationError(
                "--as-of simulation clock is only allowed for read-only previews, not --reserve",
                details={"reason": "as_of_not_allowed_on_write"},
            )
    identifier(unit_id, "unit_id")
    identifier(wave_id, "wave_id")
    if probe_run_id is not None:
        identifier(probe_run_id, "probe_run_id")
    require(
        type(min_interval_days) in (int, float)
        and math.isfinite(min_interval_days)
        and 0 < min_interval_days <= 3650,
        "min_interval_days must be a finite number in (0, 3650]",
    )
    if max_cases is not None:
        integer(max_cases, "max_cases", 1)
    if dimension is not None:
        require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")

    preview_as_of_dt = (
        timestamp(as_of).astimezone(timezone.utc) if as_of is not None else None
    )

    suite = load_suite(
        suite_version=suite_version,
        suite_file=suite_file,
        expected_sha256=expected_sha256,
    )
    sv = suite["suite_version"]
    cases_by_id = {c["case_id"]: c for c in suite["cases"]}

    requested_case_ids: list[str] | None = None
    if case_ids:
        requested_case_ids = []
        seen: set[str] = set()
        for cid in case_ids:
            clean_cid = identifier(cid, "case_id")
            if clean_cid not in cases_by_id:
                raise ValidationError(f"Unknown probe case_id {clean_cid!r} in suite {sv!r}")
            if clean_cid not in seen:
                seen.add(clean_cid)
                requested_case_ids.append(clean_cid)
        if max_cases is not None and len(requested_case_ids) > max_cases:
            raise ValidationError(
                f"Requested {len(requested_case_ids)} case(s), exceeding --max-cases={max_cases}"
            )

    approval_scope = "per_case" if requested_case_ids else "per_run"
    approval = _validate_approval(
        approver=approver,
        approval_reason=approval_reason,
        approval_expiry=approval_expiry,
        scope=approval_scope,
    )

    if not reserve and not store._readonly:
        store = MaoStore.open_readonly(store.state_dir)
    with store._connect(write=reserve) as conn:
        as_of_dt = _trusted_now_utc() if (reserve or preview_as_of_dt is None) else preview_as_of_dt
        as_of_iso = _iso_utc(as_of_dt)
        _check_or_seal_suite_conn(conn, suite, write=False)
        site = _read_site(conn)
        index = validate_site(site)
        if unit_id not in index["unit"]:
            raise NotFoundError(f"Unknown registered routing unit: {unit_id!r}")
        unit = index["unit"][unit_id]
        profile = index["profile"][unit["profile_id"]]
        pool = store._get_pool_conn(conn, unit["pool_id"])

        allowed_tiers = list(unit.get("effort_tiers", ["default"]))
        if effort is None:
            resolved_effort = "default" if "default" in allowed_tiers else allowed_tiers[0]
        else:
            identifier(effort, "effort")
            require(
                effort in allowed_tiers,
                f"effort {effort!r} is not declared on unit {unit_id!r} (allowed: {', '.join(allowed_tiers)})",
            )
            resolved_effort = effort

        supported_dims = _unit_supported_dimensions(profile)
        target_dims: set[str] | None = None
        if dimension is not None:
            target_dims = set(REVIEW) if dimension == "adversarial_review" else {dimension}
            require(
                bool(target_dims & supported_dims),
                f"Unit {unit_id!r} profile {profile['id']!r} does not declare dimension {dimension!r}",
            )

        if requested_case_ids is not None:
            selected_cases = [cases_by_id[cid] for cid in requested_case_ids]
            for c in selected_cases:
                require(
                    c["dimension"] in supported_dims,
                    f"Case {c['case_id']!r} requires dimension {c['dimension']!r} not supported by unit {unit_id!r}",
                )
                if target_dims is not None:
                    require(
                        c["dimension"] in target_dims,
                        f"Case {c['case_id']!r} has dimension {c['dimension']!r}, not requested {dimension!r}",
                    )
        else:
            selected_cases = [
                c
                for c in suite["cases"]
                if c["dimension"] in supported_dims
                and (target_dims is None or c["dimension"] in target_dims)
            ]
            if max_cases is not None:
                selected_cases = selected_cases[:max_cases]

        # Check pool scarcity policy (blind-test budget default is zero for medium/high pools).
        pool_scarcity = pool["scarcity"]
        eligible = True
        reasons: list[str] = []
        if pool_scarcity != "low":
            if approval is None:
                eligible = False
                reasons.append("scarce_pool_requires_approval")
            elif approval["_expiry_dt"] <= as_of_dt:
                eligible = False
                reasons.append("approval_expired")

        # Check frequency cap against prior probe results and reserved probe runs.
        last_timestamps: list[datetime] = []
        if target_dims is not None:
            placeholders = ",".join("?" for _ in sorted(target_dims))
            res_rows = conn.execute(
                f"SELECT evaluated_at FROM probe_results "
                f"WHERE unit_id = ? AND effort = ? AND suite_version = ? "
                f"AND dimension IN ({placeholders})",
                (unit_id, resolved_effort, sv, *sorted(target_dims)),
            ).fetchall()
        else:
            res_rows = conn.execute(
                "SELECT evaluated_at FROM probe_results "
                "WHERE unit_id = ? AND effort = ? AND suite_version = ?",
                (unit_id, resolved_effort, sv),
            ).fetchall()
        for row in res_rows:
            ts = _parse_ts(row["evaluated_at"])
            if ts is not None:
                last_timestamps.append(ts)

        run_rows = conn.execute(
            "SELECT created_at, planned_cases_json FROM probe_runs "
            "WHERE unit_id = ? AND effort = ? AND suite_version = ? AND reserved = 1",
            (unit_id, resolved_effort, sv),
        ).fetchall()
        for row in run_rows:
            if target_dims is not None:
                planned_ids = json.loads(row["planned_cases_json"])
                planned_dims = {cases_by_id[cid]["dimension"] for cid in planned_ids if cid in cases_by_id}
                if not (planned_dims & target_dims):
                    continue
            ts = _parse_ts(row["created_at"])
            if ts is not None:
                last_timestamps.append(ts)

        last_probe_dt = max(last_timestamps) if last_timestamps else None
        next_eligible_dt = (
            last_probe_dt + timedelta(days=float(min_interval_days))
            if last_probe_dt is not None
            else as_of_dt
        )
        frequency_blocked = last_probe_dt is not None and as_of_dt < next_eligible_dt
        if frequency_blocked:
            reasons.append("frequency_cap")
        if eligible and not selected_cases:
            reasons.append("no_matching_cases")

        due = bool(eligible and not frequency_blocked and selected_cases)
        public_approval = (
            {k: v for k, v in approval.items() if k != "_expiry_dt"} if approval is not None else None
        )
        public_cases = (
            [_strip_hidden_acceptance(c, include_acceptance=include_acceptance) for c in selected_cases]
            if due
            else []
        )
        payload: dict[str, Any] = {
            "unit_id": unit_id,
            "effort": resolved_effort,
            "pool_id": pool["pool_id"],
            "pool_scarcity": pool_scarcity,
            "suite_version": sv,
            "suite_sha256": suite["suite_sha256"],
            "acceptance_version": suite["acceptance_version"],
            "as_of": as_of_iso,
            "eligible": eligible,
            "due": due,
            "reasons": reasons,
            "min_interval_days": float(min_interval_days),
            "max_cases": max_cases,
            "last_probe_at": _iso_utc(last_probe_dt) if last_probe_dt is not None else None,
            "next_eligible_at": _iso_utc(next_eligible_dt),
            "cases": public_cases,
            "approval": public_approval,
            "reserved": False,
            "replayed": False,
            "reservation": None,
            "probe_run_id": None,
        }

        if not reserve:
            return payload

        planned_ids = [c["case_id"] for c in selected_cases]
        expected_approval_tuple = (
            public_approval["scope"] if public_approval else None,
            public_approval["approver"] if public_approval else None,
            public_approval["reason"] if public_approval else None,
            public_approval["expiry"] if public_approval else None,
        )

        # Q2: Enforce exact reservation-to-run binding. Never reuse released or unrelated plan_ids.
        prior_res = conn.execute(
            "SELECT * FROM pool_reservations WHERE pool_id = ? AND plan_id = ?",
            (pool["pool_id"], plan_id),
        ).fetchone()
        existing_run_by_plan = conn.execute(
            "SELECT * FROM probe_runs WHERE pool_id = ? AND plan_id = ? AND reserved = 1",
            (pool["pool_id"], plan_id),
        ).fetchone()

        if prior_res is not None:
            if existing_run_by_plan is None:
                raise ConflictError(
                    f"Pool reservation {pool['pool_id']!r}/{plan_id!r} belongs to an unrelated non-probe reservation",
                    details={
                        "reason": "plan_id_unrelated_reservation",
                        "pool_id": pool["pool_id"],
                        "plan_id": plan_id,
                    },
                )
            if prior_res["released_at"] is not None:
                raise ConflictError(
                    f"Pool reservation {pool['pool_id']!r}/{plan_id!r} was already released at {prior_res['released_at']} "
                    "and cannot be reused for a probe run",
                    details={
                        "reason": "reservation_already_released",
                        "pool_id": pool["pool_id"],
                        "plan_id": plan_id,
                        "released_at": prior_res["released_at"],
                    },
                )
            existing_approval_tuple = (
                existing_run_by_plan["approval_scope"],
                existing_run_by_plan["approver"],
                existing_run_by_plan["approval_reason"],
                existing_run_by_plan["approval_expiry"],
            )
            exact_replay = (
                existing_run_by_plan["unit_id"] == unit_id
                and existing_run_by_plan["effort"] == resolved_effort
                and existing_run_by_plan["suite_version"] == sv
                and existing_run_by_plan["suite_sha256"] == suite["suite_sha256"]
                and existing_run_by_plan["wave_id"] == wave_id
                and int(prior_res["units"]) == 1
                and prior_res["wave_id"] == wave_id
                and json.loads(existing_run_by_plan["planned_cases_json"]) == planned_ids
                and (probe_run_id is None or existing_run_by_plan["probe_run_id"] == probe_run_id)
                and existing_approval_tuple == expected_approval_tuple
            )
            if not exact_replay:
                raise ConflictError(
                    f"Pool reservation {pool['pool_id']!r}/{plan_id!r} is already bound to a different probe run",
                    details={
                        "reason": "probe_run_reservation_mismatch",
                        "pool_id": pool["pool_id"],
                        "plan_id": plan_id,
                        "existing_probe_run_id": existing_run_by_plan["probe_run_id"],
                    },
                )
            if not eligible:
                primary_reason = reasons[0] if reasons else "not_eligible"
                raise BlockedError(
                    f"Refused to replay probe reservation for unit {unit_id!r} ({resolved_effort}): {', '.join(reasons)}",
                    details={**payload, "reason": primary_reason},
                )
            payload["due"] = True
            payload["reasons"] = [r for r in reasons if r != "frequency_cap"]
            payload["cases"] = [
                _strip_hidden_acceptance(c, include_acceptance=include_acceptance)
                for c in selected_cases
            ]
            payload["reserved"] = True
            payload["replayed"] = True
            payload["reservation"] = dict(prior_res, replayed=True)
            payload["probe_run_id"] = existing_run_by_plan["probe_run_id"]
            return payload

        if existing_run_by_plan is not None:
            raise ConflictError(
                f"Probe run {existing_run_by_plan['probe_run_id']!r} already references {pool['pool_id']!r}/{plan_id!r}",
                details={
                    "reason": "probe_run_reservation_mismatch",
                    "pool_id": pool["pool_id"],
                    "plan_id": plan_id,
                },
            )
        final_run_id = probe_run_id or f"prun-{secrets.token_hex(6)}"
        if conn.execute(
            "SELECT 1 FROM probe_runs WHERE probe_run_id = ? "
            "UNION ALL SELECT 1 FROM probe_results WHERE probe_run_id = ? LIMIT 1",
            (final_run_id, final_run_id),
        ).fetchone() is not None:
            raise ConflictError(
                f"Probe run already exists: {final_run_id!r}",
                details={"reason": "probe_run_exists", "probe_run_id": final_run_id},
            )

        if not eligible or not due:
            primary_reason = reasons[0] if reasons else "not_due"
            raise BlockedError(
                f"Refused to reserve probe run for unit {unit_id!r} ({resolved_effort}): {', '.join(reasons)}",
                details={**payload, "reason": primary_reason},
            )

        _check_or_seal_suite_conn(conn, suite, write=True)
        # Never pass adjudication=True for probes so adjudication reserve_floor is strictly protected.
        reservation = store.reserve_pool(
            pool["pool_id"],
            plan_id,
            units=1,
            wave_id=wave_id,
            adjudication=False,
        )
        if reservation.get("replayed") or reservation.get("released_at") is not None:
            raise ConflictError(
                f"Refused to bind probe run to non-fresh pool reservation {pool['pool_id']!r}/{plan_id!r}",
                details={"reason": "reservation_not_fresh", "pool_id": pool["pool_id"], "plan_id": plan_id},
            )
        started_after_event = conn.execute(
            "SELECT COALESCE(MAX(event_id), 0) FROM probe_drift_events"
        ).fetchone()[0]
        try:
            conn.execute(
                "INSERT INTO probe_runs "
                "(probe_run_id, unit_id, effort, suite_version, suite_sha256, pool_id, pool_scarcity, "
                "plan_id, wave_id, reserved, planned_cases_json, approval_scope, approver, "
                "approval_reason, approval_expiry, created_at, started_after_drift_event_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?)",
                (
                    final_run_id,
                    unit_id,
                    resolved_effort,
                    sv,
                    suite["suite_sha256"],
                    pool["pool_id"],
                    pool_scarcity,
                    plan_id,
                    wave_id,
                    _canonical_json(planned_ids),
                    public_approval["scope"] if public_approval else None,
                    public_approval["approver"] if public_approval else None,
                    public_approval["reason"] if public_approval else None,
                    public_approval["expiry"] if public_approval else None,
                    as_of_iso,
                    started_after_event,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise ConflictError(f"Probe run already exists: {final_run_id!r}") from exc

        payload["reserved"] = True
        payload["replayed"] = False
        payload["reservation"] = reservation
        payload["probe_run_id"] = final_run_id
        return payload


def _deserialize_probe_result(row: sqlite3.Row) -> dict[str, Any]:
    approval = None
    if row["approver"] is not None:
        approval = {
            "scope": row["approval_scope"],
            "approver": row["approver"],
            "reason": row["approval_reason"],
            "expiry": row["approval_expiry"],
        }
    return {
        "probe_result_id": row["probe_result_id"],
        "probe_run_id": row["probe_run_id"],
        "dispatch_id": row["dispatch_id"],
        "attribution_id": row["attribution_id"],
        "unit_id": row["unit_id"],
        "effort": row["effort"],
        "suite_version": row["suite_version"],
        "suite_sha256": row["suite_sha256"],
        "case_id": row["case_id"],
        "dimension": row["dimension"],
        "task_family": row["task_family"],
        "role": row["role"],
        "verdict": row["verdict"],
        "quality_outcome": row["quality_outcome"],
        "exclusion_reason": row["exclusion_reason"],
        "is_duplicate_case": bool(row["is_duplicate_case"]),
        "approval": approval,
        "evaluated_at": row["evaluated_at"],
        "created_at": row["created_at"],
    }


def _deserialize_baseline(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "unit_id": row["unit_id"],
        "effort": row["effort"],
        "dimension": row["dimension"],
        "suite_version": row["suite_version"],
        "suite_sha256": row["suite_sha256"],
        "baseline": {
            "probe_run_id": row["baseline_run_id"],
            "n": row["baseline_n"],
            "s": row["baseline_s"],
            "pass_rate": row["baseline_pass_rate"],
            "beta_l": row["baseline_beta_l"],
            "established_at": row["baseline_established_at"],
        },
        "latest": {
            "probe_run_id": row["latest_run_id"],
            "n": row["latest_n"],
            "s": row["latest_s"],
            "pass_rate": row["latest_pass_rate"],
            "beta_l": row["latest_beta_l"],
            "evaluated_at": row["latest_evaluated_at"],
        },
        "stale": bool(row["stale"]),
        "stale_reason": row["stale_reason"],
        "stale_since": row["stale_since"],
        "updated_at": row["updated_at"],
    }


def _record_drift_event_conn(
    conn: sqlite3.Connection,
    *,
    unit_id: str,
    effort: str,
    dimension: str,
    suite_version: str,
    event_type: str,
    probe_run_id: str | None,
    actor: str,
    reason: str,
    details: dict[str, Any],
    created_at: str,
) -> dict[str, Any]:
    cur = conn.execute(
        "INSERT INTO probe_drift_events "
        "(unit_id, effort, dimension, suite_version, event_type, probe_run_id, actor, reason, details_json, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            unit_id,
            effort,
            dimension,
            suite_version,
            event_type,
            probe_run_id,
            actor,
            reason,
            _canonical_json(details),
            created_at,
        ),
    )
    return {
        "event_id": cur.lastrowid,
        "unit_id": unit_id,
        "effort": effort,
        "dimension": dimension,
        "suite_version": suite_version,
        "event_type": event_type,
        "probe_run_id": probe_run_id,
        "actor": actor,
        "reason": reason,
        "details": details,
        "created_at": created_at,
    }


def _stored_drift_policy_conn(
    conn: sqlite3.Connection, run_id: str, unit_id: str, effort: str, version: str, digest: str,
) -> dict[str, Any] | None:
    # The first recorded attempt fixes the policy even when it has no quality outcome.
    row = conn.execute(
        "SELECT drift_policy_json FROM probe_results WHERE probe_run_id = ? AND unit_id = ? "
        "AND effort = ? AND suite_version = ? AND suite_sha256 = ? "
        "ORDER BY probe_result_id LIMIT 1",
        (run_id, unit_id, effort, version, digest),
    ).fetchone()
    if row is None:
        return None
    if row["drift_policy_json"] is None:
        raise ConflictError(
            f"Probe run {run_id!r} has no recorded drift policy. Use a fresh run for drift evaluation.",
            details={"reason": "probe_drift_policy_unknown", "probe_run_id": run_id, "suite_version": version},
        )
    return json.loads(row["drift_policy_json"])


def _reservation_predates_event(run: sqlite3.Row | None, event: sqlite3.Row | None) -> bool:
    if run is None or event is None:
        return False
    starting_event = run["started_after_drift_event_id"]
    if starting_event is None:
        # Draft reservations predate the sequence marker. Same-second order is unknown.
        return run["created_at"] <= event["created_at"]
    return int(starting_event) < int(event["event_id"])


def _evaluate_complete_set_drift_conn(
    conn: sqlite3.Connection,
    *,
    suite: dict[str, Any],
    unit_id: str,
    effort: str,
    dimension: str,
    probe_run_id: str,
    evaluated_at: str,
    min_drift_n: int,
    pass_rate_drop_threshold: float,
    beta_l_drop_threshold: float,
) -> dict[str, Any]:
    sv = suite["suite_version"]
    sha = suite["suite_sha256"]
    required_cases = sorted(c["case_id"] for c in suite["cases"] if c["dimension"] == dimension)
    rows = conn.execute(
        "SELECT probe_result_id, case_id, quality_outcome FROM probe_results "
        "WHERE probe_run_id = ? AND unit_id = ? AND effort = ? AND dimension = ? "
        "AND suite_version = ? AND suite_sha256 = ? AND quality_outcome IS NOT NULL",
        (probe_run_id, unit_id, effort, dimension, sv, sha),
    ).fetchall()
    outcomes_by_case = {r["case_id"]: r["quality_outcome"] for r in rows}
    missing = [cid for cid in required_cases if cid not in outcomes_by_case]
    if missing:
        return {
            "complete_set": False,
            "completed_cases": len(required_cases) - len(missing),
            "required_cases": len(required_cases),
            "missing_cases": missing,
            "status": "incomplete",
        }

    existing = conn.execute(
        "SELECT * FROM probe_baselines "
        "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
        (unit_id, effort, dimension, sv),
    ).fetchone()
    if existing is not None and existing["suite_sha256"] != sha:
        raise SafetyError(
            f"Stored probe baseline for suite {sv!r} has a different digest",
            details={"reason": "db_suite_hash_mismatch", "suite_version": sv,
                     "expected_sha256": existing["suite_sha256"], "actual_sha256": sha},
        )

    n = len(required_cases)
    s = sum(1 for cid in required_cases if outcomes_by_case[cid] == "verified")
    pass_rate = s / n
    lower = beta_lower(n, s)
    max_result_id = max(int(r["probe_result_id"]) for r in rows)

    if n < min_drift_n:
        return {
            "complete_set": True,
            "n": n,
            "s": s,
            "pass_rate": pass_rate,
            "beta_l": lower,
            "min_drift_n": min_drift_n,
            "status": "insufficient_n",
            "stale": False,
        }

    run_start = conn.execute(
        "SELECT MIN(probe_result_id) AS first_result_id, MIN(created_at) AS first_result_at "
        "FROM probe_results WHERE probe_run_id = ? AND unit_id = ? AND effort = ? "
        "AND suite_version = ? AND suite_sha256 = ?",
        (probe_run_id, unit_id, effort, sv, sha),
    ).fetchone()
    min_result_id = int(run_start["first_result_id"])
    run_meta = conn.execute(
        "SELECT created_at, started_after_drift_event_id FROM probe_runs WHERE probe_run_id = ?", (probe_run_id,)
    ).fetchone()

    if existing is None:
        # After explicit --clear-baseline, delayed older sets predating the reset cannot establish a baseline.
        last_reset = conn.execute(
            "SELECT event_id, created_at, details_json FROM probe_drift_events "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ? "
            "AND event_type = 'baseline_reset' ORDER BY event_id DESC LIMIT 1",
            (unit_id, effort, dimension, sv),
        ).fetchone()
        if last_reset is not None:
            reset_details = json.loads(last_reset["details_json"])
            reset_anchor = reset_details.get("anchor_result_id")
            if (
                (isinstance(reset_anchor, int) and min_result_id <= reset_anchor)
                or _reservation_predates_event(run_meta, last_reset)
            ):
                return {
                    "complete_set": True,
                    "evaluated": False,
                    "status": "ignored_predates_reset",
                    "stale": False,
                    "n": n,
                    "s": s,
                    "pass_rate": pass_rate,
                    "beta_l": lower,
                }
        conn.execute(
            "INSERT INTO probe_baselines "
            "(unit_id, effort, dimension, suite_version, suite_sha256, "
            "baseline_run_id, baseline_n, baseline_s, baseline_pass_rate, baseline_beta_l, baseline_established_at, "
            "latest_run_id, latest_n, latest_s, latest_pass_rate, latest_beta_l, latest_evaluated_at, "
            "stale, stale_reason, stale_since, eval_seq, anchor_result_id, stale_anchor_result_id, "
            "evaluated_runs_json, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, NULL, 1, ?, NULL, ?, ?)",
            (
                unit_id,
                effort,
                dimension,
                sv,
                sha,
                probe_run_id,
                n,
                s,
                pass_rate,
                lower,
                evaluated_at,
                probe_run_id,
                n,
                s,
                pass_rate,
                lower,
                evaluated_at,
                max_result_id,
                _canonical_json([probe_run_id]),
                evaluated_at,
            ),
        )
        event = _record_drift_event_conn(
            conn,
            unit_id=unit_id,
            effort=effort,
            dimension=dimension,
            suite_version=sv,
            event_type="baseline_established",
            probe_run_id=probe_run_id,
            actor="coordinator",
            reason=f"Initial complete probe set baseline ({s}/{n}, L={lower:.3f})",
            details={"n": n, "s": s, "pass_rate": pass_rate, "beta_l": lower, "eval_seq": 1},
            created_at=evaluated_at,
        )
        return {
            "complete_set": True,
            "status": "baseline_established",
            "stale": False,
            "n": n,
            "s": s,
            "pass_rate": pass_rate,
            "beta_l": lower,
            "event": event,
        }

    evaluated_runs: list[str] = list(json.loads(existing["evaluated_runs_json"]))
    was_stale = bool(existing["stale"])
    if probe_run_id in evaluated_runs:
        return {
            "complete_set": True,
            "evaluated": False,
            "status": "already_evaluated",
            "stale": was_stale,
            "n": n,
            "s": s,
            "pass_rate": pass_rate,
            "beta_l": lower,
        }

    # D1: Delayed older sets predating the freeze or baseline/reset anchor cannot clear a freeze or overwrite latest.
    anchor_id = (
        int(existing["stale_anchor_result_id"] if existing["stale_anchor_result_id"] is not None else existing["anchor_result_id"])
        if was_stale
        else int(existing["anchor_result_id"])
    )
    last_freeze = None
    if was_stale:
        last_freeze = conn.execute(
            "SELECT event_id, created_at FROM probe_drift_events "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ? "
            "AND event_type = 'drift_frozen' ORDER BY event_id DESC LIMIT 1",
            (unit_id, effort, dimension, sv),
        ).fetchone()
    stale_since = existing["stale_since"]
    if (
        min_result_id <= anchor_id
        or (was_stale and stale_since is not None and run_start["first_result_at"] < stale_since)
        or _reservation_predates_event(run_meta, last_freeze)
    ):
        evaluated_runs.append(probe_run_id)
        conn.execute(
            "UPDATE probe_baselines SET evaluated_runs_json = ?, updated_at = ? "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
            (
                _canonical_json(evaluated_runs),
                evaluated_at,
                unit_id,
                effort,
                dimension,
                sv,
            ),
        )
        return {
            "complete_set": True,
            "evaluated": False,
            "status": "ignored_predates_freeze" if was_stale else "ignored_predates_baseline",
            "stale": was_stale,
            "n": n,
            "s": s,
            "pass_rate": pass_rate,
            "beta_l": lower,
        }

    evaluated_runs.append(probe_run_id)
    next_seq = int(existing["eval_seq"]) + 1
    next_anchor_id = max(int(existing["anchor_result_id"]), max_result_id)

    base_n = int(existing["baseline_n"])
    base_rate = float(existing["baseline_pass_rate"])
    base_l = float(existing["baseline_beta_l"])
    pass_rate_drop = base_rate - pass_rate
    beta_l_drop = base_l - lower

    degrade_reasons: list[str] = []
    if base_n >= min_drift_n:
        if pass_rate_drop >= pass_rate_drop_threshold - 1e-12:
            degrade_reasons.append(
                f"pass_rate_drop:{pass_rate_drop:.3f}>={pass_rate_drop_threshold:.3f}"
            )
        if beta_l_drop >= beta_l_drop_threshold - 1e-12:
            degrade_reasons.append(
                f"beta_l_drop:{beta_l_drop:.3f}>={beta_l_drop_threshold:.3f}"
            )

    if degrade_reasons:
        # Degraded run: freeze evidence as stale and NEVER lower the baseline.
        reason_str = ";".join(degrade_reasons)
        next_stale_since = existing["stale_since"] or evaluated_at
        freeze_anchor = conn.execute("SELECT MAX(probe_result_id) FROM probe_results").fetchone()[0]
        conn.execute(
            "UPDATE probe_baselines SET "
            "latest_run_id = ?, latest_n = ?, latest_s = ?, latest_pass_rate = ?, latest_beta_l = ?, "
            "latest_evaluated_at = ?, stale = 1, stale_reason = ?, stale_since = ?, "
            "eval_seq = ?, anchor_result_id = ?, stale_anchor_result_id = ?, "
            "evaluated_runs_json = ?, updated_at = ? "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
            (
                probe_run_id,
                n,
                s,
                pass_rate,
                lower,
                evaluated_at,
                reason_str,
                next_stale_since,
                next_seq,
                next_anchor_id,
                freeze_anchor,
                _canonical_json(evaluated_runs),
                evaluated_at,
                unit_id,
                effort,
                dimension,
                sv,
            ),
        )
        event = _record_drift_event_conn(
            conn,
            unit_id=unit_id,
            effort=effort,
            dimension=dimension,
            suite_version=sv,
            event_type="drift_frozen",
            probe_run_id=probe_run_id,
            actor="coordinator",
            reason=reason_str,
            details={
                "baseline_n": base_n,
                "baseline_s": int(existing["baseline_s"]),
                "baseline_pass_rate": base_rate,
                "baseline_beta_l": base_l,
                "latest_n": n,
                "latest_s": s,
                "latest_pass_rate": pass_rate,
                "latest_beta_l": lower,
                "pass_rate_drop": round(pass_rate_drop, 6),
                "beta_l_drop": round(beta_l_drop, 6),
                "anchor_result_id": freeze_anchor,
                "eval_seq": next_seq,
            },
            created_at=evaluated_at,
        )
        return {
            "complete_set": True,
            "status": "drift_frozen",
            "stale": True,
            "stale_reason": reason_str,
            "stale_since": next_stale_since,
            "n": n,
            "s": s,
            "pass_rate": pass_rate,
            "beta_l": lower,
            "baseline_pass_rate": base_rate,
            "baseline_beta_l": base_l,
            "event": event,
        }

    conn.execute(
        "UPDATE probe_baselines SET "
        "latest_run_id = ?, latest_n = ?, latest_s = ?, latest_pass_rate = ?, latest_beta_l = ?, "
        "latest_evaluated_at = ?, stale = 0, stale_reason = NULL, stale_since = NULL, "
        "eval_seq = ?, anchor_result_id = ?, stale_anchor_result_id = NULL, "
        "evaluated_runs_json = ?, updated_at = ? "
        "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
        (
            probe_run_id,
            n,
            s,
            pass_rate,
            lower,
            evaluated_at,
            next_seq,
            next_anchor_id,
            _canonical_json(evaluated_runs),
            evaluated_at,
            unit_id,
            effort,
            dimension,
            sv,
        ),
    )
    event = None
    if was_stale:
        event = _record_drift_event_conn(
            conn,
            unit_id=unit_id,
            effort=effort,
            dimension=dimension,
            suite_version=sv,
            event_type="drift_cleared_by_probe",
            probe_run_id=probe_run_id,
            actor="coordinator",
            reason=f"Non-degraded complete probe set recovered ({s}/{n}, L={lower:.3f})",
            details={
                "baseline_pass_rate": base_rate,
                "baseline_beta_l": base_l,
                "latest_n": n,
                "latest_s": s,
                "latest_pass_rate": pass_rate,
                "latest_beta_l": lower,
                "eval_seq": next_seq,
            },
            created_at=evaluated_at,
        )
    return {
        "complete_set": True,
        "status": "drift_cleared_by_probe" if was_stale else "ok",
        "stale": False,
        "n": n,
        "s": s,
        "pass_rate": pass_rate,
        "beta_l": lower,
        "baseline_pass_rate": base_rate,
        "baseline_beta_l": base_l,
        "event": event,
    }


def _validate_receipt_verdict_source(
    receipt_row: sqlite3.Row | None,
    *,
    dispatch_id: str,
    verdict: str | None,
    verdict_source: str | None,
) -> None:
    if verdict_source != "receipt":
        return
    if receipt_row is None:
        raise ConflictError(
            f"verdict_source='receipt' requires an existing receipt for dispatch {dispatch_id!r}",
            details={"reason": "missing_receipt", "dispatch_id": dispatch_id},
        )
    if verdict == "unverified":
        return
    status = receipt_row["verification_status"]
    outcome = receipt_row["outcome"]
    if status != "verified":
        raise ConflictError(
            f"verdict_source='receipt' requires an independently verified receipt for dispatch {dispatch_id!r}",
            details={"reason": "unverified_receipt", "dispatch_id": dispatch_id,
                     "outcome": outcome, "verification_status": status},
        )
    expected_outcome = "succeeded" if verdict == "verified" else "failed"
    if outcome != expected_outcome:
        raise ConflictError(
            f"Receipt outcome {outcome!r} disagrees with verdict {verdict!r} on dispatch {dispatch_id!r}",
            details={"reason": "receipt_verdict_conflict", "dispatch_id": dispatch_id},
        )



def _probe_duplicate_flag_conn(
    conn: sqlite3.Connection, run_id: str, unit_id: str, effort: str, version: str, case_id: str,
) -> int:
    previous = conn.execute(
        "SELECT probe_run_id, is_duplicate_case FROM probe_results "
        "WHERE unit_id = ? AND effort = ? AND suite_version = ? AND case_id = ? "
        "AND quality_outcome IS NOT NULL",
        (unit_id, effort, version, case_id),
    ).fetchall()
    if any(row["probe_run_id"] == run_id for row in previous):
        raise ConflictError(
            f"Probe run {run_id!r} already has a quality result for case {case_id!r}",
            details={"probe_run_id": run_id, "case_id": case_id},
        )
    return int(any(not row["is_duplicate_case"] for row in previous))


def record_probe_result(
    store: MaoStore,
    *,
    dispatch_id: str,
    unit_id: str,
    case_id: str,
    probe_run_id: str,
    effort: str | None = None,
    suite_version: str = DEFAULT_SUITE_VERSION,
    suite_file: str | Path | None = None,
    expected_sha256: str | None = None,
    verdict: str | None = None,
    verdict_source: str | None = None,
    verdict_at: str | None = None,
    approver: str | None = None,
    approval_reason: str | None = None,
    approval_expiry: str | None = None,
    as_of: str | None = None,
    notes: str = "",
    min_drift_n: int = DEFAULT_MIN_DRIFT_N,
    pass_rate_drop_threshold: float = DEFAULT_PASS_RATE_DROP_THRESHOLD,
    beta_l_drop_threshold: float = DEFAULT_BETA_L_DROP_THRESHOLD,
) -> dict[str, Any]:
    """Record a probe case result tied to a real dispatch, link evidence, dedupe, and evaluate drift."""
    _coordinator_only()
    identifier(dispatch_id, "dispatch_id")
    identifier(unit_id, "unit_id")
    identifier(case_id, "case_id")
    identifier(probe_run_id, "probe_run_id")
    integer(min_drift_n, "min_drift_n", 2)
    require(
        type(pass_rate_drop_threshold) in (int, float)
        and math.isfinite(pass_rate_drop_threshold)
        and 0 < pass_rate_drop_threshold <= 1.0,
        "pass_rate_drop_threshold must be in (0, 1]",
    )
    require(
        type(beta_l_drop_threshold) in (int, float)
        and math.isfinite(beta_l_drop_threshold)
        and 0 < beta_l_drop_threshold <= 1.0,
        "beta_l_drop_threshold must be in (0, 1]",
    )
    if not isinstance(notes, str):
        raise ValidationError("notes must be a string")
    _reject_secret_text(notes, "notes")

    if as_of is not None:
        raise ValidationError(
            "--as-of simulation clock is not allowed on write operation 'probe record'",
            details={"reason": "as_of_not_allowed_on_write"},
        )

    if verdict is None:
        require(
            verdict_source is None and verdict_at is None,
            "verdict_source and verdict_at require --verdict",
        )
    else:
        require(verdict in VERDICTS, f"verdict must be one of {', '.join(VERDICTS)}")
        if verdict_source is not None:
            require(
                verdict_source in VERDICT_SOURCES,
                f"verdict_source must be one of {', '.join(VERDICT_SOURCES)}",
            )
        if verdict_at is not None:
            timestamp(verdict_at)

    suite = load_suite(
        suite_version=suite_version,
        suite_file=suite_file,
        expected_sha256=expected_sha256,
    )
    sv = suite["suite_version"]
    sha = suite["suite_sha256"]
    acc_ver = suite["acceptance_version"]
    cases_by_id = {c["case_id"]: c for c in suite["cases"]}
    if case_id not in cases_by_id:
        raise ValidationError(f"Unknown probe case_id {case_id!r} in suite {sv!r}")
    case = cases_by_id[case_id]
    dimension = case["dimension"]
    task_family = case["task_family"]
    role = case["role"]
    difficulty = case["difficulty"]

    explicit_approval = _validate_approval(
        approver=approver,
        approval_reason=approval_reason,
        approval_expiry=approval_expiry,
        scope="per_case",
    )

    with store._connect(write=True) as conn:
        trusted_now_dt = _trusted_now_utc()
        trusted_now_iso = _iso_utc(trusted_now_dt)
        since_dt = trusted_now_dt - timedelta(days=DEFAULT_WINDOW_DAYS)

        _check_or_seal_suite_conn(conn, suite, write=True)
        disp_row = store._get_dispatch_row(conn, dispatch_id)
        if disp_row["protocol"] == "outcome-v2":
            raise ConflictError("Probe recording requires one-v1; use outcome settlement for outcome-v2 evidence")
        site = _read_site(conn)
        index = validate_site(site)
        if unit_id not in index["unit"]:
            raise NotFoundError(f"Unknown registered routing unit: {unit_id!r}")
        unit = index["unit"][unit_id]
        profile = index["profile"][unit["profile_id"]]
        pool = store._get_pool_conn(conn, unit["pool_id"])

        supported_dims = _unit_supported_dimensions(profile)
        require(
            dimension in supported_dims,
            f"Unit {unit_id!r} profile {profile['id']!r} does not declare dimension {dimension!r}",
        )

        allowed_tiers = list(unit.get("effort_tiers", ["default"]))
        if effort is None:
            worker_row = conn.execute(
                "SELECT effort FROM workers WHERE dispatch_id = ?", (dispatch_id,)
            ).fetchone()
            raw_eff = worker_row["effort"] if worker_row else None
            if isinstance(raw_eff, str) and raw_eff.strip():
                resolved_effort = raw_eff.strip()
            else:
                resolved_effort = "default" if "default" in allowed_tiers else allowed_tiers[0]
        else:
            resolved_effort = effort
        identifier(resolved_effort, "effort")
        require(
            resolved_effort in allowed_tiers,
            f"effort {resolved_effort!r} is not declared on unit {unit_id!r} (allowed: {', '.join(allowed_tiers)})",
        )

        # E1: Enforce one distinct dispatch per probe case (and idempotency on exact replay).
        existing_res = conn.execute(
            "SELECT * FROM probe_results WHERE dispatch_id = ?",
            (dispatch_id,),
        ).fetchone()
        if existing_res is not None:
            if existing_res["case_id"] != case_id:
                raise ConflictError(
                    f"Dispatch {dispatch_id!r} is already bound to probe case {existing_res['case_id']!r}; "
                    "each probe case requires a distinct dispatch",
                    details={
                        "reason": "dispatch_already_bound_to_case",
                        "dispatch_id": dispatch_id,
                        "existing_case_id": existing_res["case_id"],
                        "requested_case_id": case_id,
                    },
                )
            same = (
                existing_res["probe_run_id"] == probe_run_id
                and existing_res["unit_id"] == unit_id
                and existing_res["effort"] == resolved_effort
                and existing_res["suite_version"] == sv
                and existing_res["suite_sha256"] == sha
                and (verdict is None or existing_res["verdict"] == verdict)
            )
            if not same:
                raise ConflictError(
                    f"Probe result for dispatch {dispatch_id!r} and case {case_id!r} already exists with different fields",
                    details={"dispatch_id": dispatch_id, "case_id": case_id},
                )
            return {
                "probe_result": _deserialize_probe_result(existing_res),
                "replayed": True,
                "drift": None,
            }

        # Q2: Whenever a probe_runs row exists, enforce its stored unit, effort, pool, suite hash, and planned cases.
        run_row = conn.execute(
            "SELECT * FROM probe_runs WHERE probe_run_id = ?", (probe_run_id,)
        ).fetchone()
        if run_row is not None:
            planned_ids = json.loads(run_row["planned_cases_json"])
            run_mismatches: list[str] = []
            if run_row["unit_id"] != unit_id:
                run_mismatches.append("unit_id")
            if run_row["effort"] != resolved_effort:
                run_mismatches.append("effort")
            if run_row["pool_id"] != pool["pool_id"]:
                run_mismatches.append("pool_id")
            if run_row["suite_version"] != sv:
                run_mismatches.append("suite_version")
            if run_row["suite_sha256"] != sha:
                run_mismatches.append("suite_sha256")
            if case_id not in planned_ids:
                run_mismatches.append("case_id")
            if run_mismatches:
                raise ConflictError(
                    f"Probe run {probe_run_id!r} does not authorize this recording (mismatch on: {', '.join(run_mismatches)})",
                    details={
                        "reason": "probe_run_mismatch",
                        "probe_run_id": probe_run_id,
                        "mismatches": run_mismatches,
                        "planned_cases": planned_ids,
                    },
                )

        # Enforce scarce-pool approval (per-run or per-case, never standing, non-expired against trusted time).
        resolved_approval = explicit_approval
        if resolved_approval is None and run_row is not None and run_row["approver"] is not None:
            exp_dt = _parse_ts(run_row["approval_expiry"])
            if exp_dt is not None:
                resolved_approval = {
                    "scope": run_row["approval_scope"],
                    "approver": run_row["approver"],
                    "reason": run_row["approval_reason"],
                    "expiry": run_row["approval_expiry"],
                    "_expiry_dt": exp_dt,
                }

        if pool["scarcity"] != "low":
            if resolved_approval is None:
                raise BlockedError(
                    f"Pool {pool['pool_id']!r} has scarcity={pool['scarcity']!r}; recording a probe "
                    "requires explicit per-run/per-case approval metadata (approver, reason, expiry)",
                    details={
                        "reason": "scarce_pool_requires_approval",
                        "pool_id": pool["pool_id"],
                        "scarcity": pool["scarcity"],
                    },
                )
            if resolved_approval["_expiry_dt"] <= trusted_now_dt:
                raise BlockedError(
                    f"Approval for scarce-pool probe expired at {resolved_approval['expiry']}",
                    details={
                        "reason": "approval_expired",
                        "approval_expiry": resolved_approval["expiry"],
                        "checked_at": trusted_now_iso,
                    },
                )

        # E1 & E3: Resolve verdict via shared Phase A window-aware resolver (trusted current time).
        ledger_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM failure_ledger WHERE dispatch_id = ? ORDER BY entry_id ASC",
                (dispatch_id,),
            ).fetchall()
        ]
        contract_map = _load_contract_verdicts_by_dispatch(conn, {disp_row["task_id"]})
        contract_info = contract_map.get(dispatch_id)
        receipt_row = conn.execute(
            "SELECT outcome, verification_status, verified_at, created_at FROM receipts WHERE dispatch_id = ?",
            (dispatch_id,),
        ).fetchone()
        _validate_receipt_verdict_source(
            receipt_row,
            dispatch_id=dispatch_id,
            verdict=verdict,
            verdict_source=verdict_source,
        )

        # Check conflicts against in-window sealed contract / manual QUALITY ledger before applying explicit verdict.
        prior_resolved = resolve_dispatch_quality_outcome(
            attempt=int(disp_row["attempt"]),
            retry_of=disp_row["retry_of"],
            ledger_entries=ledger_rows,
            contract_info=contract_info,
            explicit_verdict=None,
            explicit_verdict_at=None,
            attribution_created_at=trusted_now_iso,
            receipt_outcome=receipt_row["outcome"] if receipt_row else None,
            receipt_verification_status=receipt_row["verification_status"] if receipt_row else None,
            receipt_verified_at=receipt_row["verified_at"] if receipt_row else None,
            receipt_created_at=receipt_row["created_at"] if receipt_row else None,
            dispatch_ended_at=disp_row["ended_at"],
            dispatch_created_at=disp_row["created_at"],
            since_dt=since_dt,
            as_of_dt=trusted_now_dt,
        )
        if verdict is not None:
            if prior_resolved["source"] == "contract" and verdict != prior_resolved["verdict"]:
                raise ConflictError(
                    f"Explicit verdict {verdict!r} conflicts with sealed contract verdict {prior_resolved['verdict']!r}",
                    details={
                        "dispatch_id": dispatch_id,
                        "explicit_verdict": verdict,
                        "contract_verdict": prior_resolved["verdict"],
                    },
                )
            if prior_resolved["source"] == "manual_quality_ledger" and verdict == "verified":
                raise ConflictError(
                    "Explicit verdict 'verified' conflicts with in-window manual QUALITY failure ledger entry",
                    details={"dispatch_id": dispatch_id},
                )

        resolved = resolve_dispatch_quality_outcome(
            attempt=int(disp_row["attempt"]),
            retry_of=disp_row["retry_of"],
            ledger_entries=ledger_rows,
            contract_info=contract_info,
            explicit_verdict=verdict,
            explicit_verdict_at=verdict_at or trusted_now_iso if verdict is not None else None,
            attribution_created_at=trusted_now_iso,
            receipt_outcome=receipt_row["outcome"] if receipt_row else None,
            receipt_verification_status=receipt_row["verification_status"] if receipt_row else None,
            receipt_verified_at=receipt_row["verified_at"] if receipt_row else None,
            receipt_created_at=receipt_row["created_at"] if receipt_row else None,
            dispatch_ended_at=disp_row["ended_at"],
            dispatch_created_at=disp_row["created_at"],
            since_dt=since_dt,
            as_of_dt=trusted_now_dt,
        )
        exclusion_reason: str | None = resolved["exclusion_reason"]
        quality_outcome: str | None = resolved["quality_outcome"]
        recorded_verdict: str = resolved["verdict"]
        if resolved["category"] == "retry":
            if verdict is not None:
                recorded_verdict = verdict
            elif contract_info is not None:
                recorded_verdict = (
                    "verified"
                    if contract_info["kind"] == "verified"
                    else ("refuted" if contract_info["kind"] in ("quality_refuted", "contract_violation") else "unverified")
                )
        pass_explicit_verdict_to_evidence = bool(
            verdict is not None
            and (
                resolved["source"] == "explicit"
                or (resolved["category"] == "retry" and contract_info is None)
                or (
                    resolved["category"] == "outside_window"
                    and prior_resolved["source"] not in ("contract", "manual_quality_ledger")
                )
            )
        )

        is_duplicate_case = (
            _probe_duplicate_flag_conn(conn, probe_run_id, unit_id, resolved_effort, sv, case_id)
            if quality_outcome is not None else 0
        )

        # E2: Reject any pre-existing manual evidence attribution on this dispatch; reserve probe mode for this path.
        existing_attr = conn.execute(
            "SELECT attribution_id, mode, dimension FROM dispatch_evidence WHERE dispatch_id = ? LIMIT 1",
            (dispatch_id,),
        ).fetchone()
        if existing_attr is not None:
            raise ConflictError(
                f"Dispatch {dispatch_id!r} already has an existing evidence attribution "
                f"(attribution_id={existing_attr['attribution_id']}, mode={existing_attr['mode']!r}); "
                "probe recording requires a fresh unattributed dispatch",
                details={
                    "reason": "existing_manual_attribution",
                    "dispatch_id": dispatch_id,
                    "attribution_id": int(existing_attr["attribution_id"]),
                },
            )

        ev_kwargs: dict[str, Any] = {
            "dispatch_id": dispatch_id,
            "unit_id": unit_id,
            "task_family": task_family,
            "role": role,
            "dimension": dimension,
            "effort": resolved_effort,
            "mode": "probe",
            "acceptance_version": acc_ver,
            "difficulty": difficulty,
            "notes": notes,
            "_allow_probe_mode": True,
        }
        if pass_explicit_verdict_to_evidence:
            ev_kwargs["verdict"] = verdict
            ev_kwargs["verdict_source"] = verdict_source
            ev_kwargs["verdict_at"] = verdict_at or trusted_now_iso
        drift_policy = _stored_drift_policy_conn(conn, probe_run_id, unit_id, resolved_effort, sv, sha)
        if drift_policy is None:
            drift_policy = {
                "min_drift_n": min_drift_n,
                "pass_rate_drop_threshold": pass_rate_drop_threshold,
                "beta_l_drop_threshold": beta_l_drop_threshold,
            }
        attr = record_evidence(store, **ev_kwargs)
        attribution_id = int(attr["attribution_id"])
        cur = conn.execute(
            "INSERT INTO probe_results "
            "(probe_run_id, dispatch_id, attribution_id, unit_id, effort, suite_version, suite_sha256, "
            "case_id, dimension, task_family, role, verdict, quality_outcome, exclusion_reason, "
            "is_duplicate_case, approval_scope, approver, approval_reason, approval_expiry, "
            "evaluated_at, created_at, drift_policy_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                probe_run_id,
                dispatch_id,
                attribution_id,
                unit_id,
                resolved_effort,
                sv,
                sha,
                case_id,
                dimension,
                task_family,
                role,
                recorded_verdict,
                quality_outcome,
                exclusion_reason,
                is_duplicate_case,
                resolved_approval["scope"] if resolved_approval else None,
                resolved_approval["approver"] if resolved_approval else None,
                resolved_approval["reason"] if resolved_approval else None,
                resolved_approval["expiry"] if resolved_approval else None,
                trusted_now_iso,
                trusted_now_iso,
                _canonical_json(drift_policy),
            ),
        )
        res_row = conn.execute(
            "SELECT * FROM probe_results WHERE probe_result_id = ?", (cur.lastrowid,)
        ).fetchone()
        assert res_row is not None

        # D1: Only evaluate drift on quality-counted results (excluded/unverified rows never lift a freeze).
        if quality_outcome is not None:
            drift: dict[str, Any] | None = _evaluate_complete_set_drift_conn(
                conn,
                suite=suite,
                unit_id=unit_id,
                effort=resolved_effort,
                dimension=dimension,
                probe_run_id=probe_run_id,
                evaluated_at=trusted_now_iso,
                **drift_policy,
            )
        else:
            drift = {
                "complete_set": False,
                "evaluated": False,
                "status": "not_evaluated",
                "reason": exclusion_reason or "unverified",
            }
        return {
            "probe_result": _deserialize_probe_result(res_row),
            "replayed": False,
            "drift": drift,
        }


def reconcile_probe_receipt_conn(store: MaoStore, conn: sqlite3.Connection, dispatch_id: str) -> None:
    probe = conn.execute("SELECT * FROM probe_results WHERE dispatch_id = ?", (dispatch_id,)).fetchone()
    if probe is None or probe["attribution_id"] is None:
        return
    attribution = conn.execute(
        "SELECT * FROM dispatch_evidence WHERE attribution_id = ?", (probe["attribution_id"],)
    ).fetchone()
    assert attribution is not None
    reconcile_probe_verdict_conn(
        store, conn, attribution_row=attribution, probe_row=probe,
        verdict=attribution["verdict"], verdict_source=attribution["verdict_source"],
        verdict_at=attribution["verdict_at"], notes=attribution["notes"], record_verdict=False,
    )


def reconcile_probe_verdict_conn(
    store: MaoStore,
    conn: sqlite3.Connection,
    *,
    attribution_row: sqlite3.Row,
    probe_row: sqlite3.Row | None,
    verdict: str | None,
    verdict_source: str | None,
    verdict_at: str | None,
    notes: str,
    record_verdict: bool = True,
) -> dict[str, Any]:
    """Resolve a probe evidence update and reconcile its result within the caller's transaction."""
    dispatch_id = str(attribution_row["dispatch_id"])
    if probe_row is None:
        raise ConflictError(
            f"Probe attribution on dispatch {dispatch_id!r} has no corresponding probe_results record",
            details={"reason": "orphan_probe_attribution", "dispatch_id": dispatch_id},
        )
    if (
        probe_row["dispatch_id"] != dispatch_id
        or attribution_row["legacy_probe_label"]
        or probe_row["dimension"] != attribution_row["dimension"]
        or probe_row["unit_id"] != attribution_row["unit_id"]
        or probe_row["effort"] != attribution_row["effort"]
        or probe_row["task_family"] != attribution_row["task_family"]
        or probe_row["role"] != attribution_row["role"]
        or probe_row["attribution_id"] != attribution_row["attribution_id"]
    ):
        raise ConflictError(
            f"Probe attribution on dispatch {dispatch_id!r} disagrees with probe_results identity",
            details={"reason": "probe_attribution_mismatch", "dispatch_id": dispatch_id},
        )

    trusted_now_dt = _trusted_now_utc()
    trusted_now_iso = _iso_utc(trusted_now_dt)
    since_dt = trusted_now_dt - timedelta(days=DEFAULT_WINDOW_DAYS)

    disp_row = store._get_dispatch_row(conn, dispatch_id)
    ledger_rows = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM failure_ledger WHERE dispatch_id = ? ORDER BY entry_id ASC",
            (dispatch_id,),
        ).fetchall()
    ]
    contract_map = _load_contract_verdicts_by_dispatch(conn, {disp_row["task_id"]})
    contract_info = contract_map.get(dispatch_id)
    receipt_row = conn.execute(
        "SELECT outcome, verification_status, verified_at, created_at FROM receipts WHERE dispatch_id = ?",
        (dispatch_id,),
    ).fetchone()
    _validate_receipt_verdict_source(
        receipt_row,
        dispatch_id=dispatch_id,
        verdict=verdict,
        verdict_source=verdict_source,
    )

    resolver_inputs = dict(
        attempt=int(disp_row["attempt"]),
        retry_of=disp_row["retry_of"],
        ledger_entries=ledger_rows,
        contract_info=contract_info,
        attribution_created_at=attribution_row["created_at"],
        receipt_outcome=receipt_row["outcome"] if receipt_row else None,
        receipt_verification_status=receipt_row["verification_status"] if receipt_row else None,
        receipt_verified_at=receipt_row["verified_at"] if receipt_row else None,
        receipt_created_at=receipt_row["created_at"] if receipt_row else None,
        dispatch_ended_at=disp_row["ended_at"],
        dispatch_created_at=disp_row["created_at"],
        since_dt=since_dt,
        as_of_dt=trusted_now_dt,
    )
    if record_verdict:
        prior = resolve_dispatch_quality_outcome(
            explicit_verdict=None, explicit_verdict_at=None, **resolver_inputs
        )
        if prior["source"] in ("contract", "manual_quality_ledger") and verdict != prior["verdict"]:
            raise ConflictError(
                f"Late verdict {verdict!r} conflicts with the {prior['source']} verdict {prior['verdict']!r}",
                details={"reason": "probe_verdict_conflict", "dispatch_id": dispatch_id},
            )

    resolved = resolve_dispatch_quality_outcome(
        explicit_verdict=verdict, explicit_verdict_at=verdict_at, **resolver_inputs
    )
    new_quality_outcome = resolved["quality_outcome"]
    old_quality_outcome = probe_row["quality_outcome"]
    if old_quality_outcome is not None and new_quality_outcome != old_quality_outcome:
        raise ConflictError(
            f"Late evidence would change recorded probe quality for dispatch {dispatch_id!r}",
            details={"reason": "probe_verdict_conflict", "dispatch_id": dispatch_id,
                     "recorded_outcome": old_quality_outcome, "resolved_outcome": new_quality_outcome},
        )

    new_exclusion = resolved["exclusion_reason"]
    new_verdict = verdict if resolved["category"] == "retry" and verdict is not None else resolved["verdict"]
    probe_result_id = int(probe_row["probe_result_id"])
    probe_run_id = str(probe_row["probe_run_id"])
    unit_id = str(probe_row["unit_id"])
    effort = str(probe_row["effort"])
    sv = str(probe_row["suite_version"])
    sha = str(probe_row["suite_sha256"])
    case_id = str(probe_row["case_id"])
    dimension = str(probe_row["dimension"])

    is_dup = int(probe_row["is_duplicate_case"])
    became_quality = old_quality_outcome is None and new_quality_outcome is not None
    drift_policy = None
    if became_quality:
        is_dup = _probe_duplicate_flag_conn(conn, probe_run_id, unit_id, effort, sv, case_id)
        drift_policy = _stored_drift_policy_conn(conn, probe_run_id, unit_id, effort, sv, sha)
        assert drift_policy is not None

    if record_verdict:
        conn.execute(
            "UPDATE dispatch_evidence SET verdict = ?, verdict_source = ?, verdict_at = ?, notes = ? "
            "WHERE attribution_id = ?",
            (verdict, verdict_source, verdict_at, notes, attribution_row["attribution_id"]),
        )
    if (
        record_verdict or became_quality or new_verdict != probe_row["verdict"]
        or new_exclusion != probe_row["exclusion_reason"]
    ):
        conn.execute(
            "UPDATE probe_results SET verdict = ?, quality_outcome = ?, exclusion_reason = ?, "
            "is_duplicate_case = ?, evaluated_at = ? "
            "WHERE probe_result_id = ?",
            (new_verdict, new_quality_outcome, new_exclusion, is_dup, trusted_now_iso, probe_result_id),
        )

    drift = None
    if drift_policy is not None:
        suite_row = conn.execute(
            "SELECT suite_sha256, content_json FROM probe_suites WHERE suite_version = ?", (sv,)
        ).fetchone()
        verified_suite = _verify_stored_suite_row(
            suite_row, expected_version=sv, expected_sha256=sha
        )
        drift = _evaluate_complete_set_drift_conn(
            conn,
            suite=verified_suite,
            unit_id=unit_id,
            effort=effort,
            dimension=dimension,
            probe_run_id=probe_run_id,
            evaluated_at=trusted_now_iso,
            **drift_policy,
        )

    updated = conn.execute(
        "SELECT * FROM dispatch_evidence WHERE attribution_id = ?", (attribution_row["attribution_id"],)
    ).fetchone()
    assert updated is not None
    return dict(_deserialize_attribution(updated), replayed=False, probe_reconciled=True, drift=drift)


def list_probe_results(
    store: MaoStore,
    *,
    unit_id: str | None = None,
    probe_run_id: str | None = None,
    suite_version: str | None = None,
    dimension: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    integer(limit, "limit", 1)
    clauses: list[str] = []
    params: list[Any] = []
    if unit_id is not None:
        identifier(unit_id, "unit_id")
        clauses.append("unit_id = ?")
        params.append(unit_id)
    if probe_run_id is not None:
        identifier(probe_run_id, "probe_run_id")
        clauses.append("probe_run_id = ?")
        params.append(probe_run_id)
    if suite_version is not None:
        identifier(suite_version, "suite_version")
        clauses.append("suite_version = ?")
        params.append(suite_version)
    if dimension is not None:
        require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
        clauses.append("dimension = ?")
        params.append(dimension)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with store._connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM probe_results{where} ORDER BY probe_result_id DESC LIMIT ?",
            (*params, limit),
        ).fetchall()
        return [_deserialize_probe_result(r) for r in rows]


def get_probe_status(
    store: MaoStore,
    *,
    unit_id: str | None = None,
    effort: str | None = None,
    dimension: str | None = None,
    suite_version: str | None = None,
    stale_only: bool = False,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if unit_id is not None:
        identifier(unit_id, "unit_id")
        clauses.append("unit_id = ?")
        params.append(unit_id)
    if effort is not None:
        identifier(effort, "effort")
        clauses.append("effort = ?")
        params.append(effort)
    if dimension is not None:
        require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
        clauses.append("dimension = ?")
        params.append(dimension)
    if suite_version is not None:
        identifier(suite_version, "suite_version")
        clauses.append("suite_version = ?")
        params.append(suite_version)
    if stale_only:
        clauses.append("stale = 1")
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with store._connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM probe_baselines{where} ORDER BY unit_id, effort, dimension, suite_version",
            tuple(params),
        ).fetchall()
        return [_deserialize_baseline(r) for r in rows]


def reset_probe_baseline(
    store: MaoStore,
    *,
    unit_id: str,
    dimension: str,
    reason: str,
    effort: str = "default",
    suite_version: str = DEFAULT_SUITE_VERSION,
    actor: str = "coordinator",
    from_run_id: str | None = None,
    clear_baseline: bool = False,
) -> dict[str, Any]:
    """Explicit coordinator baseline reset clearing stale freeze with full audit trail."""
    _coordinator_only()
    identifier(unit_id, "unit_id")
    identifier(effort, "effort")
    identifier(suite_version, "suite_version")
    identifier(actor, "actor")
    require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
    require(isinstance(reason, str) and reason.strip(), "reason must be a non-empty string")
    _reject_secret_text(reason, "reason")
    if from_run_id is not None:
        identifier(from_run_id, "from_run_id")
        require(not clear_baseline, "Specify either --from-run or --clear-baseline, not both")

    with store._connect(write=True) as conn:
        now = _iso_utc(_trusted_now_utc())
        existing = conn.execute(
            "SELECT * FROM probe_baselines "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
            (unit_id, effort, dimension, suite_version),
        ).fetchone()
        if existing is None:
            raise NotFoundError(
                f"No probe baseline found for unit={unit_id!r}, effort={effort!r}, "
                f"dimension={dimension!r}, suite_version={suite_version!r}"
            )
        previous = _deserialize_baseline(existing)
        max_result_id = int(
            conn.execute("SELECT COALESCE(MAX(probe_result_id), 0) FROM probe_results").fetchone()[0]
        )

        # P1: Always rehash and validate the persisted suite body against version, baseline, and shipped pin before use.
        suite_row = conn.execute(
            "SELECT content_json, suite_sha256 FROM probe_suites WHERE suite_version = ?",
            (suite_version,),
        ).fetchone()
        verified_suite = _verify_stored_suite_row(
            suite_row,
            expected_version=suite_version,
            expected_sha256=existing["suite_sha256"],
        )

        if clear_baseline:
            conn.execute(
                "DELETE FROM probe_baselines "
                "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
                (unit_id, effort, dimension, suite_version),
            )
            event = _record_drift_event_conn(
                conn,
                unit_id=unit_id,
                effort=effort,
                dimension=dimension,
                suite_version=suite_version,
                event_type="baseline_reset",
                probe_run_id=None,
                actor=actor,
                reason=reason.strip(),
                details={
                    "mode": "cleared",
                    "previous": previous,
                    "anchor_result_id": max_result_id,
                },
                created_at=now,
            )
            return {"baseline": None, "cleared": True, "event": event}

        if from_run_id is not None:
            required_cases = sorted(
                c["case_id"] for c in verified_suite["cases"] if c["dimension"] == dimension
            )
            if not required_cases:
                raise SafetyError(
                    f"Verified probe suite {suite_version!r} has no cases for dimension {dimension!r}",
                    details={"suite_version": suite_version, "dimension": dimension},
                )
            run_rows = conn.execute(
                "SELECT case_id, quality_outcome, evaluated_at FROM probe_results "
                "WHERE probe_run_id = ? AND unit_id = ? AND effort = ? AND dimension = ? "
                "AND suite_version = ? AND suite_sha256 = ? AND quality_outcome IS NOT NULL",
                (from_run_id, unit_id, effort, dimension, suite_version, verified_suite["suite_sha256"]),
            ).fetchall()
            outcomes = {r["case_id"]: r["quality_outcome"] for r in run_rows}
            missing = [cid for cid in required_cases if cid not in outcomes]
            if missing:
                raise ConflictError(
                    f"Cannot adopt incomplete probe run {from_run_id!r} as baseline (missing: {', '.join(missing)})",
                    details={"probe_run_id": from_run_id, "missing_cases": missing},
                )
            new_n = len(required_cases)
            new_s = sum(1 for cid in required_cases if outcomes[cid] == "verified")
            new_rate = new_s / new_n
            new_l = beta_lower(new_n, new_s)
            new_run = from_run_id
            new_at = max(r["evaluated_at"] for r in run_rows)
        else:
            new_run = existing["latest_run_id"]
            new_n = int(existing["latest_n"])
            new_s = int(existing["latest_s"])
            new_rate = float(existing["latest_pass_rate"])
            new_l = float(existing["latest_beta_l"])
            new_at = existing["latest_evaluated_at"]

        evaluated_runs = list(json.loads(existing["evaluated_runs_json"]))
        if new_run not in evaluated_runs:
            evaluated_runs.append(new_run)
        next_seq = int(existing["eval_seq"]) + 1
        next_anchor = max(int(existing["anchor_result_id"]), max_result_id)

        conn.execute(
            "UPDATE probe_baselines SET "
            "baseline_run_id = ?, baseline_n = ?, baseline_s = ?, baseline_pass_rate = ?, "
            "baseline_beta_l = ?, baseline_established_at = ?, "
            "stale = 0, stale_reason = NULL, stale_since = NULL, "
            "eval_seq = ?, anchor_result_id = ?, stale_anchor_result_id = NULL, "
            "evaluated_runs_json = ?, updated_at = ? "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
            (
                new_run,
                new_n,
                new_s,
                new_rate,
                new_l,
                new_at,
                next_seq,
                next_anchor,
                _canonical_json(evaluated_runs),
                now,
                unit_id,
                effort,
                dimension,
                suite_version,
            ),
        )
        updated_row = conn.execute(
            "SELECT * FROM probe_baselines "
            "WHERE unit_id = ? AND effort = ? AND dimension = ? AND suite_version = ?",
            (unit_id, effort, dimension, suite_version),
        ).fetchone()
        assert updated_row is not None
        updated = _deserialize_baseline(updated_row)
        event = _record_drift_event_conn(
            conn,
            unit_id=unit_id,
            effort=effort,
            dimension=dimension,
            suite_version=suite_version,
            event_type="baseline_reset",
            probe_run_id=new_run,
            actor=actor,
            reason=reason.strip(),
            details={
                "mode": "adopted_run",
                "previous": previous,
                "new_baseline": updated["baseline"],
                "eval_seq": next_seq,
                "anchor_result_id": next_anchor,
            },
            created_at=now,
        )
        return {"baseline": updated, "cleared": False, "event": event}


def list_drift_events(
    store: MaoStore,
    *,
    unit_id: str | None = None,
    dimension: str | None = None,
    suite_version: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    integer(limit, "limit", 1)
    clauses: list[str] = []
    params: list[Any] = []
    if unit_id is not None:
        identifier(unit_id, "unit_id")
        clauses.append("unit_id = ?")
        params.append(unit_id)
    if dimension is not None:
        require(dimension in EVIDENCE_DIMENSIONS, f"dimension must be one of {', '.join(EVIDENCE_DIMENSIONS)}")
        clauses.append("dimension = ?")
        params.append(dimension)
    if suite_version is not None:
        identifier(suite_version, "suite_version")
        clauses.append("suite_version = ?")
        params.append(suite_version)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with store._connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM probe_drift_events{where} ORDER BY event_id DESC LIMIT ?",
            (*params, limit),
        ).fetchall()
        return [
            {
                "event_id": r["event_id"],
                "unit_id": r["unit_id"],
                "effort": r["effort"],
                "dimension": r["dimension"],
                "suite_version": r["suite_version"],
                "event_type": r["event_type"],
                "probe_run_id": r["probe_run_id"],
                "actor": r["actor"],
                "reason": r["reason"],
                "details": json.loads(r["details_json"]),
                "created_at": r["created_at"],
            }
            for r in rows
        ]
