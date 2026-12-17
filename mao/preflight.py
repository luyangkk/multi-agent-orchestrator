"""Local, non-interactive CLI discovery. No prompts, credentials or model calls."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
from typing import Any

from mao.adapters import CODEX_EXEC_FLAGS, DEFAULT_AGY_MODE, DEFAULT_CLAUDE_PERMISSION_MODE, describe_adapter
from mao.errors import ValidationError
from mao.models import ADAPTER_NAMES, ensure_private_dir, open_regular_nofollow, read_bounded_utf8_fd


DEFAULT_TTL = 300
# Only these modes are probed. A help flag is evidence of syntax, not of enforcement.
_MODES = {
    "claude": ("-p", "--permission-mode", DEFAULT_CLAUDE_PERMISSION_MODE),
    "agy": ("-p", "--mode", DEFAULT_AGY_MODE, "--sandbox"),
    "codex": ("exec", "--sandbox", "read-only"),
}
_VERSION = re.compile(
    r"^(?:(?:claude(?: code)?|agy|codex(?:-cli)?)\s+)?(?:version\s+)?v?"
    r"([0-9]{1,8}(?:\.[0-9]{1,8}){1,3})(?=[\s+-]|$)", re.I | re.M
)


def _probe_output(path: str, args: tuple[str, ...], home: str) -> str:
    # Do not pass through credentials, per-user CLI settings, project files or stdin.
    try:
        result = subprocess.run(
            [path, *args], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=4, cwd=home,
            env={"HOME": home, "PATH": os.environ.get("PATH", os.defpath)},
            encoding="utf-8", errors="replace", check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return result.stdout if result.returncode == 0 else ""


def _supports_mode(name: str, help_text: str) -> bool | None:
    if not help_text.strip():
        return None
    tokens = set(re.findall(r"[\w-]+", help_text))
    if "--print" in tokens:
        tokens.add("-p")
    return all(part in tokens for part in _MODES[name])


def _config_present(name: str) -> bool | None:
    # Directory metadata is only a hint. Even an empty CLI home may exist before login.
    config = {
        "claude": os.environ.get("CLAUDE_CONFIG_DIR") or "~/.claude",
        "agy": "~/.gemini/antigravity-cli",
        "codex": os.environ.get("CODEX_HOME") or "~/.codex",
    }
    try:
        return Path(config[name]).expanduser().is_dir()
    except (OSError, RuntimeError):
        return None


def _probe(name: str, home: str) -> dict[str, Any]:
    path = shutil.which(name)
    version = None
    supported = None
    flags = None
    if path:
        path = os.path.abspath(path)
        match = _VERSION.search(_probe_output(path, ("--version",), home))
        if match:
            version = match.group(1)
        help_text = _probe_output(path, ("--help",), home)
        supported = _supports_mode(name, help_text)
        if name == "codex" and help_text:
            if re.search(r"\bexec\b", help_text):
                exec_help = _probe_output(path, ("exec", "--help"), home)
                tokens = set(re.findall(r"[\w-]+", exec_help))
                flags = [aliases[0] for aliases in CODEX_EXEC_FLAGS if tokens.intersection(aliases)]
                supported = len(flags) == len(CODEX_EXEC_FLAGS) and {"workspace-write", "read-only"} <= tokens
            else:
                supported = False
    result = {
        "path": path, "version": version, "headless_supported": supported,
        "config_dir_present": _config_present(name),
    }
    if name == "codex":
        result["exec_flags"] = flags
    return result


def _read_cache(path: Path, ttl: float) -> dict[str, Any] | None:
    try:
        fd = open_regular_nofollow(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        cache = json.loads(read_bounded_utf8_fd(fd, path=path, max_bytes=32768))
        stamp = datetime.fromisoformat(cache["cached_at"])
        if stamp.tzinfo is None or not 0 <= time.time() - stamp.timestamp() < ttl:
            return None
        for name in _MODES:
            item = cache["agents"][name]
            binary = item["path"]
            if binary is not None and (not isinstance(binary, str) or Path(binary).name != name):
                return None
            version = item["version"]
            if version is not None and not re.fullmatch(r"[0-9]{1,8}(?:\.[0-9]{1,8}){1,3}", version):
                return None
            for field in ("config_dir_present", "headless_supported"):
                if item[field] is not None and not isinstance(item[field], bool):
                    return None
            if name == "codex":
                flags = item["exec_flags"]
                known_flags = tuple(aliases[0] for aliases in CODEX_EXEC_FLAGS)
                if flags is not None and (
                    not isinstance(flags, list) or any(flag not in known_flags for flag in flags)
                ):
                    return None
        return cache
    except (OSError, ValidationError, KeyError, TypeError, ValueError, OverflowError, RecursionError):
        return None


def preflight(
    state_dir: Path, *, ttl: float = DEFAULT_TTL, refresh: bool = False
) -> dict[str, Any]:
    if not math.isfinite(ttl) or ttl < 0:
        raise ValidationError("ttl must be a finite non-negative number of seconds")
    ensure_private_dir(state_dir)
    path = state_dir / "preflight.json"
    cache = None if refresh or ttl == 0 else _read_cache(path, ttl)
    from_cache = cache is not None
    if cache is None:
        with tempfile.TemporaryDirectory() as home:
            agents = {name: _probe(name, home) for name in _MODES}
        cache = {
            "cached_at": datetime.fromtimestamp(time.time(), timezone.utc).isoformat(),
            "agents": agents,
        }
        # Atomic publication keeps concurrent readers from seeing a partial probe.
        tmp = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=state_dir, delete=False)
        try:
            with tmp:
                json.dump(cache, tmp)
            os.replace(tmp.name, path)
        except BaseException:
            Path(tmp.name).unlink(missing_ok=True)
            raise

    reports = {}
    for name, mode in _MODES.items():
        item = cache["agents"][name]
        reports[name] = {
            "binary_found": item["path"] is not None,
            "path": item["path"],
            "version": item["version"],
            "login_state": "unknown",
            "login_probe": {"method": "config_dir", "present": item["config_dir_present"]},
            "headless_mode": " ".join(mode),
            "headless_supported": item["headless_supported"],
        }
        if name == "codex":
            reports[name]["exec_flags"] = item.get("exec_flags")
    return {
        "cached_at": cache["cached_at"], "from_cache": from_cache, "ttl": ttl, "agents": reports,
        "adapters": {name: describe_adapter(name).to_dict() for name in ADAPTER_NAMES},
    }
