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
from typing import Any

from mao.errors import SafetyError, ValidationError

SCHEMA_VERSION = 16
CAPABILITIES = ("outcome", "quick-dispatch-v1", "workflow-v1", "workflow-live-v1", "workflow-auto-v1",
                "workflow-solo-v1", "workflow-optimize-v1", "capability-eval-v1", "workflow-learning-v1",
                "workflow-shadow-v1", "learning-dataset-v1", "workflow-evaluation-v1", "workflow-pricing-v1",
                "workflow-fallback-v1")

SCARCITY = ("low", "medium", "high")

FAILURE_CLASSES = ("INFRA", "QUOTA", "TRUNCATION", "CONTRACT_VIOLATION", "QUALITY")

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
ADAPTER_NAMES = ("claude", "agy", "codex", "generic")

DEFAULT_TIMEOUT_SEC = 1800
DEFAULT_STALL_TIMEOUT_SEC = 300
DEFAULT_STARTUP_GRACE_SEC = 30
DEFAULT_CIRCUIT_BREAK_FAILURES = 3
DEFAULT_COORDINATOR_RECIPIENT = "coordinator"
MAX_RECEIPT_FILE_BYTES = 1024 * 1024


def validate_pool_policy(scarcity: str, floor: int, cap: int | None) -> None:
    if scarcity not in SCARCITY:
        raise ValidationError("scarcity must be low, medium or high")
    if type(floor) is not int or not 0 <= floor <= (cap or 0):
        raise ValidationError("reserve_floor must be between zero and per_wave_cap")


def wave_block(cap: int | None, used: int, units: int, floor: int, adjudication: bool) -> str | None:
    if cap is not None:
        if used + units > cap:
            return "wave_cap"
        if not adjudication and used + units > cap - floor:
            return "reserve_floor"
    return None


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def dispatch_timestamp() -> str:
    # Do not round a dispatch window down to the previous second. A protected
    # file can change and the receipt can arrive in that same second.
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def utc_today_str() -> str:
    """Return current UTC date as YYYY-MM-DD."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _parse_proc_stat(stat_content: str) -> dict[str, Any] | None:
    """Parse Linux /proc/<pid>/stat into state, ppid, pgrp, session, and starttime."""
    rparen = stat_content.rfind(")")
    if rparen == -1:
        return None
    fields = stat_content[rparen + 1 :].split()
    if not fields:
        return None
    result: dict[str, Any] = {"state": fields[0]}
    if len(fields) >= 4:
        try:
            result["ppid"] = int(fields[1])
            result["pgrp"] = int(fields[2])
            result["session"] = int(fields[3])
        except ValueError:
            pass
    if len(fields) >= 20:
        result["starttime"] = fields[19]
    return result


def _is_proc_stat_dead(stat_content: str) -> bool:
    """Return True if Linux /proc/<pid>/stat content reports a zombie or dead process."""
    parsed = _parse_proc_stat(stat_content)
    return bool(parsed) and parsed["state"] in ("Z", "X", "x")


def _is_ps_stat_dead(stat_output: str) -> bool:
    """Return True if BSD/macOS `ps -o stat=` output reports a zombie or dead process."""
    state = stat_output.strip()
    return bool(state) and state[0] in ("Z", "X", "x")


def _ps_bin() -> str:
    return "/bin/ps" if os.path.isfile("/bin/ps") else "ps"


def _ps_utc_env() -> dict[str, str]:
    return {"LC_ALL": "C", "TZ": "UTC", "PATH": "/bin:/usr/bin"}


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
        try:
            proc = subprocess.run(
                [_ps_bin(), "-o", "stat=", "-p", str(pid)],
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


def get_process_start_token(pid: int | None) -> str | None:
    """Return a stable OS process-start identity token for a live non-zombie PID, or None."""
    if pid is None or pid <= 0:
        return None
    if os.path.isdir("/proc"):
        stat_path = Path(f"/proc/{pid}/stat")
        try:
            content = stat_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return None
        parsed = _parse_proc_stat(content)
        if not parsed or parsed["state"] in ("Z", "X", "x"):
            return None
        starttime = parsed.get("starttime")
        if starttime:
            return f"linux:{starttime}"
        return None

    try:
        proc = subprocess.run(
            [_ps_bin(), "-o", "stat=,lstart=", "-p", str(pid)],
            stdin=subprocess.DEVNULL,
            env=_ps_utc_env(),
            capture_output=True,
            text=True,
            timeout=2.0,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    line = proc.stdout.strip()
    if not line:
        return None
    parts = line.split(None, 1)
    if len(parts) < 2:
        return None
    stat_str, lstart_raw = parts[0], parts[1]
    if _is_ps_stat_dead(stat_str):
        return None
    lstart_norm = " ".join(lstart_raw.split())
    if not lstart_norm:
        return None
    prefix = "darwin" if sys.platform == "darwin" else "posix"
    return f"{prefix}:{lstart_norm}"


def list_live_pgid_pids(pgid: int | None) -> list[int]:
    """Return sorted live (non-zombie) PIDs currently belonging to POSIX process group pgid."""
    if pgid is None or pgid <= 0:
        return []
    try:
        os.killpg(pgid, 0)
        killpg_eperm = False
    except ProcessLookupError:
        return []
    except PermissionError:
        killpg_eperm = True
    except OSError:
        return []

    if os.path.isdir("/proc"):
        live: list[int] = []
        try:
            entries = os.listdir("/proc")
        except OSError:
            return [pgid] if not killpg_eperm else []
        for name in entries:
            if not name.isdigit():
                continue
            try:
                content = Path(f"/proc/{name}/stat").read_text(
                    encoding="utf-8", errors="replace"
                )
            except OSError:
                continue
            parsed = _parse_proc_stat(content)
            if (
                parsed
                and parsed.get("pgrp") == pgid
                and parsed["state"] not in ("Z", "X", "x")
            ):
                live.append(int(name))
        return sorted(live)

    if sys.platform == "darwin":
        cmd = [_ps_bin(), "-g", str(pgid), "-o", "pid=,pgid=,stat="]
    else:
        cmd = [_ps_bin(), "-eo", "pid=,pgid=,stat="]

    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            env=_ps_utc_env(),
            capture_output=True,
            text=True,
            timeout=2.0,
        )
    except (OSError, subprocess.SubprocessError):
        return [pgid] if not killpg_eperm else []

    if proc.returncode == 0:
        live = []
        for raw_line in proc.stdout.splitlines():
            parts = raw_line.split()
            if len(parts) < 3:
                continue
            try:
                p_pid = int(parts[0])
                p_pgid = int(parts[1])
            except ValueError:
                continue
            if p_pgid == pgid and not _is_ps_stat_dead(parts[2]):
                live.append(p_pid)
        return sorted(live)

    # On BSD/macOS, `ps -g <pgid>` exits 1 with empty stderr when no processes exist in pgid.
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return []
    except OSError:
        pass
    if proc.returncode == 1 and not proc.stderr.strip():
        return []
    return [pgid] if not killpg_eperm else []


def is_pgid_alive(pgid: int | None) -> bool:
    """Return True if any live (non-zombie) process currently belongs to process group pgid."""
    return bool(list_live_pgid_pids(pgid))


def inspect_worker_process(
    pid: int | None,
    pgid: int | None,
    *,
    expected_start_token: str | None = None,
    check_pgid: bool = True,
) -> dict[str, Any]:
    """Inspect leader PID + owned PGID liveness while guarding against OS PID recycling."""
    own_pgid = os.getpgrp()
    raw_leader_alive = is_pid_alive(pid)
    pid_recycled = False
    identity_verified = True

    if raw_leader_alive and expected_start_token is not None:
        current_token = get_process_start_token(pid)
        if current_token is not None and current_token != expected_start_token:
            pid_recycled = True
            identity_verified = False
            leader_alive = False
        elif current_token is None:
            leader_alive = is_pid_alive(pid)
            identity_verified = False
        else:
            leader_alive = True
    else:
        leader_alive = raw_leader_alive

    pgid_live_pids: list[int] = []
    if not pid_recycled and check_pgid and pgid is not None and pgid > 0 and pgid != own_pgid:
        pgid_live_pids = list_live_pgid_pids(pgid)

    pgid_alive = bool(pgid_live_pids)
    group_alive = bool(leader_alive or pgid_alive)
    return {
        "leader_alive": leader_alive,
        "pgid_alive": pgid_alive,
        "pgid_live_pids": pgid_live_pids,
        "group_alive": group_alive,
        "pid_recycled": pid_recycled,
        "identity_verified": identity_verified,
    }


def is_confirmed_remote_exit(worker: dict[str, Any]) -> bool:
    """Return True only when local evidence proves no remote process remains alive."""
    reason = worker.get("termination_reason")
    if reason == "spawn_failed":
        return True
    if reason == "normal_exit":
        exit_code = worker.get("exit_code")
        return (
            isinstance(exit_code, int)
            and not isinstance(exit_code, bool)
            and 0 <= exit_code < 128
            and exit_code != 124
        )
    return False


def compute_worker_liveness(
    worker: dict[str, Any],
    *,
    pid_alive: bool,
    sup_alive: bool,
    pgid_alive: bool | None = None,
) -> str:
    """Return Orca-aligned 3-state liveness verdict: 'live', 'exited', or 'unverifiable'."""
    status = worker["status"]
    host = worker.get("host", "local")
    pid = worker.get("pid")
    pgid = worker.get("pgid")
    sup_pid = worker.get("supervisor_pid")
    reason = worker.get("termination_reason")
    term_pending = bool(worker.get("termination_pending"))
    exit_confirmed_at = worker.get("exit_confirmed_at")
    group_alive = bool(pid_alive or (pgid_alive if pgid_alive is not None else False))

    if host != "local":
        if status == "abandoned":
            return "unverifiable"
        if status == "starting":
            if (sup_pid is not None and sup_alive) or group_alive:
                return "live"
            return "unverifiable"
        if group_alive:
            return "live"
        if status in ("exited", "released") and is_confirmed_remote_exit(worker):
            return "exited"
        return "unverifiable"

    if status == "starting":
        if (sup_pid is not None and sup_alive) or group_alive:
            return "live"
        return "unverifiable"

    if status == "abandoned":
        if group_alive:
            return "live"
        if exit_confirmed_at is not None:
            return "exited"
        if pid is None and pgid is None:
            return "unverifiable"
        return "exited"

    if group_alive:
        return "live"

    if term_pending and sup_pid is not None and sup_alive:
        return "live"

    if pid is None and pgid is None:
        if exit_confirmed_at is not None:
            return "exited"
        if reason in ("supervisor_crashed", "startup_timeout"):
            return "unverifiable"
        if status in ("exited", "stopped", "timed_out", "released"):
            return "exited"
        return "unverifiable"

    return "exited"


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


# Only resolve OS-owned prefixes. Resolving the suffix could hide a replaced
# task directory or result file from the no-follow checks at verification.
_SYSTEM_ALIASES = {
    prefix: os.path.realpath(prefix)
    for prefix in ("/var", "/tmp", "/etc")
    if sys.platform == "darwin"
}


def normalize_system_alias(path: str) -> str:
    for prefix, target in _SYSTEM_ALIASES.items():
        if path == prefix or path.startswith(prefix + "/"):
            return target + path[len(prefix):]
    return path


def canonicalize_local_path(path_value: str, field_name: str = "path") -> str:
    """Expand '~' and resolve relative local paths against cwd preserving user symlinks."""
    if not isinstance(path_value, str) or not path_value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    if "\x00" in path_value:
        raise ValidationError(f"{field_name} must not contain NUL bytes")
    return normalize_system_alias(os.path.abspath(os.path.expanduser(path_value.strip())))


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


def _coordinator_only(
    message: str = "Contract creation and evaluation require a coordinator process",
) -> None:
    """Guard against worker calls; not authentication of the OS user."""
    if any(key in os.environ for key in ("MAO_DISPATCH_ID", "MAO_LAUNCH_TOKEN", "MAO_TASK_ID")):
        raise SafetyError(message)
