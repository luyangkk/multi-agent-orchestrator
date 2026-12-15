"""Core enums, constants, and timestamp helpers for mao."""

from __future__ import annotations

from datetime import datetime, timezone
import errno
import os
from pathlib import Path
import re
import stat
import subprocess
import sys

from mao.errors import SafetyError, ValidationError

SCHEMA_VERSION = 4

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
MAX_RECEIPT_FILE_BYTES = 1024 * 1024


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


def _is_ps_stat_dead(stat_output: str) -> bool:
    """Return True if BSD/macOS `ps -o stat=` output reports a zombie or dead process."""
    state = stat_output.strip()
    return bool(state) and state[0] in ("Z", "X", "x")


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
            return True
    except OSError:
        pass

    # On macOS (no /proc), check BSD `ps` for zombie ('Z') state so long-lived callers
    # do not observe stale pid_alive=True for exited, unreaped children.
    if sys.platform == "darwin":
        ps_bin = "/bin/ps" if os.path.isfile("/bin/ps") else "ps"
        try:
            proc = subprocess.run(
                [ps_bin, "-o", "stat=", "-p", str(pid)],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=2.0,
            )
            if proc.returncode == 0:
                if _is_ps_stat_dead(proc.stdout):
                    return False
            else:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return False
                except OSError:
                    pass
        except (OSError, subprocess.SubprocessError):
            pass
    return True


_SAFE_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]*$")


def validate_safe_id(value: object, field_name: str) -> str:
    """Validate an identifier/slug safe for filenames and paths (no slashes or '..')."""
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    cleaned = value.strip()
    if ".." in cleaned or not _SAFE_ID_RE.fullmatch(cleaned):
        raise ValidationError(
            f"{field_name} {cleaned!r} must match [a-zA-Z0-9][a-zA-Z0-9._-]* and must not contain '..'",
            details={field_name: cleaned},
        )
    return cleaned


def canonicalize_local_path(path_value: str, field_name: str = "path") -> str:
    """Expand '~' and resolve relative local paths against cwd without dereferencing symlinks."""
    if not isinstance(path_value, str) or not path_value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    if "\x00" in path_value:
        raise ValidationError(f"{field_name} must not contain NUL bytes")
    return os.path.abspath(os.path.expanduser(path_value.strip()))


def normalize_task_path(
    path_value: str, field_name: str = "path", *, remote: bool = False
) -> str:
    """Normalize a task path without prematurely expanding '~' for potential remote hosts."""
    if not isinstance(path_value, str) or not path_value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    if "\x00" in path_value:
        raise ValidationError(f"{field_name} must not contain NUL bytes")
    cleaned = path_value.strip()
    if remote or cleaned.startswith("~"):
        return cleaned
    return os.path.abspath(cleaned)


def harden_private_dir(dir_path: Path, *, reject_symlink: bool = False) -> None:
    """Enforce POSIX 0o700 permissions on a mao-managed directory and reject unsafe foreign-owned dirs."""
    if os.name == "nt":
        return
    if reject_symlink and dir_path.is_symlink():
        raise SafetyError(
            f"Refused symlinked directory: {dir_path}",
            details={"path": str(dir_path)},
        )
    st = dir_path.stat()
    if not stat.S_ISDIR(st.st_mode):
        raise OSError(errno.ENOTDIR, "Not a directory", str(dir_path))
    mode = stat.S_IMODE(st.st_mode)
    current_uid = os.getuid()
    if st.st_uid != current_uid:
        if mode & (stat.S_IWGRP | stat.S_IWOTH):
            raise SafetyError(
                f"Unsafe directory {dir_path}: group/world-writable ({oct(mode)}) and not owned by current user",
                details={
                    "path": str(dir_path),
                    "mode": oct(mode),
                    "owner_uid": st.st_uid,
                    "current_uid": current_uid,
                },
            )
        return
    if mode != 0o700:
        try:
            os.chmod(dir_path, 0o700)
        except OSError:
            # Best-effort on filesystems that reject chmod (e.g. certain mounts).
            pass


def ensure_private_dir(dir_path: Path, *, reject_symlink: bool = False) -> None:
    """Create a mao-managed directory with POSIX 0o700 permissions and tighten pre-existing modes."""
    if reject_symlink and dir_path.is_symlink():
        raise SafetyError(
            f"Refused symlinked directory: {dir_path}",
            details={"path": str(dir_path)},
        )
    dir_path.mkdir(mode=0o700, parents=True, exist_ok=True)
    harden_private_dir(dir_path, reject_symlink=reject_symlink)


def open_regular_nofollow(
    path: Path,
    flags: int,
    mode: int = 0o600,
    *,
    harden_mode: int | None = None,
) -> int:
    """Open a regular file without following symlinks and verify S_ISREG on the opened descriptor."""
    path_str = str(path)
    try:
        lst = os.lstat(path_str)
    except FileNotFoundError:
        lst = None
    if lst is not None:
        if stat.S_ISLNK(lst.st_mode):
            raise OSError(errno.ELOOP, "Refused symlink path", path_str)
        if not stat.S_ISREG(lst.st_mode):
            raise OSError(errno.EINVAL, "Refused non-regular file", path_str)

    open_flags = flags | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(path_str, open_flags, mode)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, "Refused non-regular file", path_str)
        if harden_mode is not None and os.name != "nt":
            if st.st_uid == os.getuid() and stat.S_IMODE(st.st_mode) != harden_mode:
                try:
                    os.fchmod(fd, harden_mode)
                except OSError:
                    pass
        return fd
    except BaseException:
        os.close(fd)
        raise


def read_bounded_utf8_fd(
    fd: int,
    *,
    max_bytes: int = MAX_RECEIPT_FILE_BYTES,
    path: Path | str | None = None,
) -> str:
    """Read at most max_bytes from an open file descriptor and decode strictly as UTF-8."""
    try:
        fh = os.fdopen(fd, "rb")
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        raise

    label = str(path) if path is not None else "<fd>"
    with fh:
        st = os.fstat(fh.fileno())
        if st.st_size > max_bytes:
            raise ValidationError(
                f"File {label} exceeds maximum allowed size of {max_bytes} bytes",
                details={
                    "path": str(path) if path is not None else None,
                    "reason": "too_large",
                    "size_bytes": int(st.st_size),
                    "max_bytes": max_bytes,
                },
            )
        raw = fh.read(max_bytes + 1)

    if len(raw) > max_bytes:
        raise ValidationError(
            f"File {label} exceeds maximum allowed size of {max_bytes} bytes",
            details={
                "path": str(path) if path is not None else None,
                "reason": "too_large",
                "size_bytes": len(raw),
                "max_bytes": max_bytes,
            },
        )
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValidationError(
            f"Invalid UTF-8 in {label}: {exc}",
            details={
                "path": str(path) if path is not None else None,
                "reason": "invalid_utf8",
                "error": str(exc),
            },
        ) from exc
