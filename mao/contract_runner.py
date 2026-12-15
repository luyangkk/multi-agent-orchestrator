"""POSIX filesystem and process boundaries shared by baseline and verification."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import errno
import os
from pathlib import Path
import selectors
import signal
import stat
import subprocess
import tempfile
import time
from typing import Any, Iterator

from mao.errors import ValidationError


OUTPUT_LIMIT = 64 * 1024
_EXCLUDED = {".mao", ".git", ".hg", ".svn"}
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def relative_path(value: Any) -> str:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValidationError("Expected a non-empty relative path")
    path = Path(value)
    if path.is_absolute() or ".." in path.parts or _EXCLUDED.intersection(path.parts):
        raise ValidationError("Path must stay within the contract tree")
    return str(path)


@contextmanager
def _directory(path: Path) -> Iterator[int]:
    """Walk the sealed absolute path without following even intermediate links."""
    fd = os.open(path.anchor, _DIR_FLAGS)
    try:
        for part in path.parts[1:]:
            child = os.open(part, _DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def validate_check(raw: Any, root: Path) -> dict[str, Any]:
    if not isinstance(raw, dict) or raw.keys() - {"argv", "expected_exit", "timeout_sec", "cwd"}:
        raise ValidationError("Each check must specify argv and only supported check fields")
    argv = raw.get("argv")
    if (not isinstance(argv, list) or not argv
            or not all(isinstance(a, str) and "\x00" not in a for a in argv)
            or not argv[0].strip()):
        raise ValidationError("argv must be a non-empty list of strings with an executable")
    if Path(argv[0]).name.lower().removesuffix(".exe") in {
        "sh", "bash", "dash", "ash", "zsh", "ksh", "fish", "csh", "tcsh", "pwsh", "powershell", "cmd",
    }:
        raise ValidationError("Specify a check executable directly, without a shell")
    expected = raw.get("expected_exit", 0)
    if type(expected) is not int or not 0 <= expected <= 255:
        raise ValidationError("expected_exit must be an integer from 0 to 255")
    timeout = raw.get("timeout_sec", 30)
    if type(timeout) not in (int, float) or not 0 < timeout <= 86400:
        raise ValidationError("timeout_sec must be positive and at most 86400 seconds")
    cwd = relative_path(raw.get("cwd", "."))
    try:
        with _directory(root / cwd):
            pass
    except OSError as exc:
        raise ValidationError("cwd must be an existing directory without symlinks") from exc
    return {"argv": argv, "expected_exit": expected, "timeout_sec": timeout, "cwd": cwd}


def _file_hash(parent: int, name: str) -> tuple[str, os.stat_result]:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise OSError("Expected a regular file")
        digest = hashlib.sha256()
        for chunk in iter(lambda: stream.read(128 * 1024), b""):
            digest.update(chunk)
        after = os.fstat(fd)
        if before.st_ctime_ns != after.st_ctime_ns:
            raise OSError("File changed while hashing")
        return digest.hexdigest(), after


def protected_state(root: Path, name: str) -> dict[str, Any]:
    """Never read a replacement link, FIFO or device. Preserve timing for attribution."""
    result = {"path": name, "sha256": None, "mtime_ns": None}
    try:
        # Stop at the first missing/replaced component. Never attribute a
        # missing root using a timestamp from outside the contract tree.
        with _directory(root) as fd:
            parent = os.dup(fd)
        try:
            parts = Path(name).parts
            for i, part in enumerate(parts):
                try:
                    info = os.stat(part, dir_fd=parent, follow_symlinks=False)
                except FileNotFoundError:
                    return dict(result, error="missing", mtime_ns=os.fstat(parent).st_mtime_ns)
                if i == len(parts) - 1:
                    if not stat.S_ISREG(info.st_mode):
                        return dict(result, error="not_regular", mtime_ns=info.st_mtime_ns)
                    digest, info = _file_hash(parent, part)
                    return dict(result, sha256=digest, mtime_ns=info.st_mtime_ns)
                if not stat.S_ISDIR(info.st_mode):
                    return dict(result, error="not_directory", mtime_ns=info.st_mtime_ns)
                try:
                    child = os.open(part, _DIR_FLAGS, dir_fd=parent)
                except OSError as exc:
                    # The ancestor may have changed since the no-follow stat.
                    if exc.errno == errno.ENOENT:
                        return dict(result, error="missing", mtime_ns=os.fstat(parent).st_mtime_ns)
                    if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                        replacement = os.stat(part, dir_fd=parent, follow_symlinks=False)
                        if not stat.S_ISDIR(replacement.st_mode):
                            return dict(result, error="not_directory", mtime_ns=replacement.st_mtime_ns)
                    raise
                os.close(parent)
                parent = child
        finally:
            os.close(parent)
    except OSError:
        pass
    return dict(result, error="unreadable_or_unsafe")


def _raise_walk_error(exc: OSError) -> None:
    # fwalk would otherwise silently omit unreadable subtrees.
    raise exc


def snapshot(root: Path, state_dir: Path) -> dict[str, str]:
    files = {}
    with _directory(root) as fd:
        for base, dirs, names, parent in os.fwalk(
            ".", dir_fd=fd, follow_symlinks=False, onerror=_raise_walk_error
        ):
            for name in names + dirs:
                path = Path(base) / name
                if name in _EXCLUDED or root / path == state_dir:
                    if name in dirs:
                        dirs.remove(name)
                    continue
                info = os.stat(name, dir_fd=parent, follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    continue
                if stat.S_ISLNK(info.st_mode):
                    target = os.readlink(name, dir_fd=parent)
                    digest = hashlib.sha256(os.fsencode(target)).hexdigest()
                elif stat.S_ISREG(info.st_mode):
                    digest, info = _file_hash(parent, name)
                else:
                    digest = "special"
                files[str(path)] = f"{info.st_mode:o}:{digest}"
    return files


def _capture(proc: subprocess.Popen, deadline: float, output: bytearray, digest: Any) -> None:
    """Drain both streams without unbounded buffering, including after leader exit."""
    assert proc.stdout is not None
    with selectors.DefaultSelector() as selector:
        selector.register(proc.stdout, selectors.EVENT_READ)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not selector.select(remaining):
                raise subprocess.TimeoutExpired(proc.args, 0)
            chunk = os.read(proc.stdout.fileno(), OUTPUT_LIMIT)
            if not chunk:
                break
            digest.update(chunk)
            # One extra byte distinguishes exact fits from truncation even on timeout.
            output.extend(chunk[:OUTPUT_LIMIT + 1 - len(output)])
    # EOF alone doesn't imply exit. Keep the leader unreaped until group
    # cleanup wherever waitid supports WNOWAIT, preventing PGID reuse.
    if hasattr(os, "waitid") and hasattr(os, "WNOWAIT"):
        flags = os.WEXITED | os.WNOHANG | os.WNOWAIT
        while True:
            event = os.waitid(os.P_PID, proc.pid, flags)
            if event is not None and event.si_pid == proc.pid:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(proc.args, 0)
            time.sleep(min(0.005, remaining))
    else:
        proc.wait(timeout=max(0, deadline - time.monotonic()))


def _execute(check: dict, directory: int, cwd: Path, home: str, output: bytearray, digest: Any) -> int:
    env = {"PATH": os.environ.get("PATH", os.defpath), "HOME": home, "TMPDIR": home,
           "PYTHONDONTWRITEBYTECODE": "1"}
    if "LANG" in os.environ:
        env["LANG"] = os.environ["LANG"]
    # Linux procfs pins the validated directory. On macOS the pathname
    # fallback leaves a race between validation and the child's chdir.
    pinned = Path(f"/proc/self/fd/{directory}")
    deadline = time.monotonic() + check["timeout_sec"]
    with subprocess.Popen(
        check["argv"], cwd=pinned if pinned.is_dir() else cwd, env=env,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        start_new_session=True,
    ) as proc:
        try:
            _capture(proc, deadline, output, digest)
        finally:
            # Also kill background children that redirected both streams.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        return proc.wait()


def run_check(root: Path, check: dict[str, Any], *, skip: bool = False) -> dict[str, Any]:
    started = time.monotonic()
    output = bytearray()
    digest = hashlib.sha256()
    code = None
    status = "skipped"
    if not skip:
        try:
            cwd = root / check["cwd"]
            with _directory(cwd) as directory, tempfile.TemporaryDirectory() as home:
                code = _execute(check, directory, cwd, home, output, digest)
            status = "passed" if code == check["expected_exit"] else "failed"
            if code < 0:
                status = "signal"
        except subprocess.TimeoutExpired:
            status = "timeout"
        except (OSError, ValueError):
            status = "error"
    truncated = len(output) > OUTPUT_LIMIT
    del output[OUTPUT_LIMIT:]
    return {
        "status": status, "exit_code": code, "expected_exit": check["expected_exit"],
        "duration_ms": round((time.monotonic() - started) * 1000, 3),
        "output": output.decode("utf-8", errors="replace"),
        "output_sha256": digest.hexdigest(), "output_hash_scope": "drained_stream",
        "truncated": truncated,
    }
