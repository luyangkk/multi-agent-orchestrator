"""Shared CLI parsing, formatting, and safe file I/O helpers."""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
from pathlib import Path
import sys
from typing import Any, NoReturn, Sequence

from mao.errors import ValidationError
from mao.models import (
    MAX_RECEIPT_FILE_BYTES,
    open_regular_nofollow,
    read_bounded_utf8_fd,
)

CLI_GROUPS: frozenset[str] = frozenset({
    "workflow", "plan", "registry", "evidence", "shadow", "probe", "worktree",
    "preflight", "ledger", "contract", "pool", "run", "task", "dispatch",
    "worker", "msg", "check", "gate", "receipt", "request", "db",
    "workspace", "outcome", "effect", "capability", "learning",
})

GROUP_MODULES: dict[str, str] = {
    "capability": "mao.cli.capability",
    "learning": "mao.cli.learning",
    "workflow": "mao.orchestration.cli",
    "plan": "mao.cli.routing",
    "registry": "mao.cli.routing",
    "evidence": "mao.cli.routing",
    "shadow": "mao.cli.routing",
    "probe": "mao.cli.routing",
    "preflight": "mao.cli.routing",
    "ledger": "mao.cli.routing",
    "pool": "mao.cli.routing",
    "worktree": "mao.cli.isolation",
    "contract": "mao.cli.isolation",
    "run": "mao.cli.core",
    "task": "mao.cli.core",
    "gate": "mao.cli.core",
    "request": "mao.cli.core",
    "db": "mao.cli.core",
    "dispatch": "mao.cli.execution",
    "worker": "mao.cli.execution",
    "receipt": "mao.cli.execution",
    "msg": "mao.cli.messaging",
    "check": "mao.cli.messaging",
    "workspace": "mao.cli.outcomes",
    "outcome": "mao.cli.outcomes",
    "effect": "mao.cli.outcomes",
}


def open_cli_store(state_dir: Path) -> Any:
    """Open MaoStore with WAL lock retry while honoring mock.patch('mao.cli.MaoStore')."""
    from mao.db import MaoStore as real_store, open_store
    cli_mod = sys.modules.get("mao.cli")
    patched = getattr(cli_mod, "MaoStore", real_store) if cli_mod is not None else real_store
    if patched is real_store:
        return open_store(state_dir)
    return patched(state_dir)


def _resolve_state_dir(cli_value: str | None) -> Path:
    if cli_value:
        return Path(cli_value).expanduser().resolve()
    env_val = os.environ.get("MAO_STATE_DIR")
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (Path.cwd() / ".mao").resolve()


def _parse_csv_list(values: list[str] | None) -> list[str]:
    if not values:
        return []
    result: list[str] = []
    for item in values:
        for part in item.split(","):
            stripped = part.strip()
            if stripped:
                result.append(stripped)
    return result


def _parse_options_arg(raw: str | None) -> list[str]:
    if not raw:
        return []
    stripped = raw.strip()
    if stripped.startswith("["):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"Invalid JSON in --options: {exc}") from exc
        if not isinstance(parsed, list) or not all(isinstance(x, str) for x in parsed):
            raise ValidationError("--options JSON must be a list of strings")
        return [x.strip() for x in parsed if x.strip()]
    return [part.strip() for part in stripped.split(",") if part.strip()]


def _read_text_or_file(
    text: str | None,
    file_path: str | None,
    *,
    text_flag: str,
    file_flag: str,
    required: bool = True,
    default: str = "",
) -> str:
    if text is not None and file_path is not None:
        raise ValidationError(f"Specify at most one of {text_flag} or {file_flag}")
    if file_path is not None:
        p = Path(file_path)
        try:
            fd = open_regular_nofollow(p, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
            value = read_bounded_utf8_fd(fd, max_bytes=MAX_RECEIPT_FILE_BYTES, path=p)
        except FileNotFoundError as exc:
            raise ValidationError(f"File not found for {file_flag}: {p}") from exc
        except ValidationError:
            raise
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.EINVAL, errno.EISDIR):
                raise ValidationError(
                    f"Refused symlink or non-regular file for {file_flag} ({p}): {exc}"
                ) from exc
            raise ValidationError(f"Could not read {file_flag} ({p}): {exc}") from exc
    elif text is not None:
        value = text
    else:
        value = default
    if required and not value.strip():
        raise ValidationError(f"Provide non-empty input via {text_flag} or {file_flag}")
    return value


def _resolve_env_arg(
    cli_val: str | None,
    env_var: str,
    flag_name: str,
    *,
    required: bool = True,
) -> str | None:
    if cli_val is not None and str(cli_val).strip():
        return str(cli_val).strip()
    env_val = os.environ.get(env_var)
    if env_val is not None and env_val.strip():
        return env_val.strip()
    if required:
        raise ValidationError(f"Missing required {flag_name} (pass {flag_name} or set ${env_var})")
    return None


def _validate_wait_params(timeout: float, poll_interval: float) -> None:
    if not math.isfinite(timeout) or timeout < 0:
        raise ValidationError(
            "--timeout must be a non-negative finite number",
            details={"timeout": timeout},
        )
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValidationError(
            "--poll-interval must be a positive finite number",
            details={"poll_interval": poll_interval},
        )


def _print_output(data: Any, *, as_json: bool, human_text: str | None = None) -> None:
    if as_json:
        print(json.dumps(data, indent=2))
        return
    if human_text is not None:
        print(human_text)
        return
    print(json.dumps(data, indent=2))


def _format_table(headers: list[str], rows: list[list[str]]) -> str:
    if not rows:
        return "(none)"
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    lines = [
        "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)),
        "  ".join("-" * widths[i] for i in range(len(headers))),
    ]
    for row in rows:
        lines.append("  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)))
    return "\n".join(lines)


class _CliUsageError(Exception):
    """Internal exception raised by _MaoArgumentParser.error() for structured handling."""

    def __init__(self, message: str, usage: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.usage = usage


class _MaoArgumentParser(argparse.ArgumentParser):
    """ArgumentParser subclass that raises _CliUsageError instead of printing plain text and exiting."""

    def error(self, message: str) -> NoReturn:
        raise _CliUsageError(message, self.format_usage())


def _argv_has_flag(argv: Sequence[str], flag: str) -> bool:
    """Return True if flag appears in argv before any '--' passthrough separator."""
    for token in argv:
        if token == "--":
            break
        if token == flag:
            return True
    return False


def _emit_error(
    *,
    as_json: bool,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> None:
    if as_json:
        err_obj = {
            "error": {
                "code": code,
                "message": message,
                "details": details if details is not None else {},
            }
        }
        print(json.dumps(err_obj, indent=2), file=sys.stderr)
    else:
        print(f"error [{code}]: {message}", file=sys.stderr)


def _detect_cli_group(raw_argv: Sequence[str]) -> str | None:
    """Return the invoked top-level command group if safe to build only its subparser."""
    skip_next = False
    for token in raw_argv:
        if skip_next:
            skip_next = False
            continue
        if token == "--":
            return None
        if token in ("-h", "--help"):
            return None
        if token == "--state-dir":
            skip_next = True
            continue
        if token.startswith("--state-dir="):
            continue
        if token.startswith("-"):
            continue
        return token if token in CLI_GROUPS else None
    return None


def _routing_file(path: str) -> dict:
    def unique(pairs: list) -> dict:
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValidationError("Duplicate JSON key")
        return result

    try:
        fd = open_regular_nofollow(Path(path), os.O_RDONLY | os.O_NONBLOCK)
        content = read_bounded_utf8_fd(fd, path=path, max_bytes=1024 * 1024)
        data = json.loads(content, object_pairs_hook=unique)
        if not isinstance(data, dict):
            raise ValidationError("Expected a routing JSON object")
        json.dumps(data, allow_nan=False)
        return data
    except (OSError, ValueError, RecursionError) as exc:
        raise ValidationError("Expected a regular UTF-8 routing JSON file") from exc

