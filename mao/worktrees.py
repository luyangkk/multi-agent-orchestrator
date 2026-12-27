"""Opt-in local Git worktree write isolation with single-writer DB invariants."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import sys
from typing import Any

try:  # POSIX advisory locks (released automatically by the kernel if the holder crashes).
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    _fcntl = None  # type: ignore[assignment]
try:  # pragma: no cover - Windows fallback only
    import msvcrt as _msvcrt  # type: ignore[import-not-found]
except ImportError:
    _msvcrt = None  # type: ignore[assignment]

from mao.contracts import _coordinator_only
from mao.db import MaoStore, _deserialize_worker
from mao.errors import ConflictError, MaoError, NotFoundError, SafetyError, ValidationError
from mao.models import (
    ACTIVE_WORKER_STATUSES,
    MAX_RECEIPT_FILE_BYTES,
    compute_worker_liveness,
    dispatch_timestamp,
    ensure_private_dir,
    inspect_worker_process,
    is_pid_alive,
    open_regular_nofollow,
    read_bounded_utf8_fd,
    utc_now_iso,
)
from mao.routing_data import _reject_secret_text, identifier, require


WORKTREE_STATUSES = ("creating", "active", "stale", "removing", "removed", "reconcile_needed")
CLAIM_STATUSES = ("active", "released", "stale")
_DEFAULT_GIT_TIMEOUT_SEC = 30.0
_REMOTE_URL_RE = re.compile(r"^(?:[a-zA-Z][a-zA-Z0-9+.-]*://|[^/\s]+@[^/\s:]+:)")
_GIT_BIN_CACHE: tuple[str, str] | None = None


def _git_bin() -> str:
    global _GIT_BIN_CACHE
    current_path = os.environ.get("PATH", os.defpath)
    if _GIT_BIN_CACHE is not None and _GIT_BIN_CACHE[0] == current_path:
        return _GIT_BIN_CACHE[1]
    found = shutil.which("git", path=current_path)
    if not found:
        raise MaoError("git executable not found on PATH", details={"reason": "git_not_found"})
    _GIT_BIN_CACHE = (current_path, found)
    return found


def _run_git(
    args: list[str],
    *,
    cwd: Path,
    timeout_sec: float = _DEFAULT_GIT_TIMEOUT_SEC,
) -> subprocess.CompletedProcess[str]:
    """Run git with argv-only subprocess, no shell, timeout, and hardened config-free env."""
    git = _git_bin()
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "HOME": os.devnull,
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_ALLOW_PROTOCOL": "",
        "LC_ALL": "C",
    }
    cmd = [
        git,
        "--no-optional-locks",
        "--no-replace-objects",
        "-c", "core.fsmonitor=false",
        *args,
    ]
    try:
        return subprocess.run(
            cmd,
            cwd=str(cwd),
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise MaoError(
            f"git command timed out after {timeout_sec}s",
            details={"reason": "git_timeout", "timeout_sec": timeout_sec, "cmd": args[:2]},
        ) from exc
    except OSError as exc:
        raise MaoError(
            f"Failed to execute git: {exc}",
            details={"reason": "git_exec_error"},
        ) from exc


def _reject_remote_repo_path(repo_path: str) -> None:
    if not isinstance(repo_path, str) or not repo_path.strip():
        raise ValidationError("repo path must be a non-empty string")
    if "\x00" in repo_path:
        raise ValidationError("repo path must not contain NUL bytes")
    stripped = repo_path.strip()
    if _REMOTE_URL_RE.match(stripped):
        # S1: Never echo raw remote URLs (which may embed userinfo/tokens) in errors or JSON details.
        raise ValidationError(
            "Worktrees are supported for local git repositories only; remote URLs are not supported",
            details={"reason": "remote_not_supported"},
        )


def _paths_overlap(a: Path, b: Path) -> bool:
    return a == b or a.is_relative_to(b) or b.is_relative_to(a)


def _find_symlink_component(path: Path) -> Path | None:
    parts = path.parts
    if not parts:
        return None
    cur = Path(parts[0])
    for part in parts[1:]:
        cur = cur / part
        if os.path.lexists(str(cur)):
            if os.path.islink(str(cur)) and not _is_darwin_system_alias(cur):
                return cur
    return None


def _is_real_dir_nofollow(path_str: str) -> bool:
    path = Path(path_str)
    if _find_symlink_component(path) is not None:
        return False
    try:
        st = os.lstat(path_str)
    except OSError:
        return False
    return stat.S_ISDIR(st.st_mode)


def _is_darwin_system_alias(path: Path) -> bool:
    if sys.platform != "darwin":
        return False
    s = str(path)
    return s in ("/var", "/tmp", "/etc") and os.path.realpath(s) == "/private" + s


def _validate_local_git_repo(repo_path: str) -> tuple[Path, Path]:
    """Verify repo_path is a local non-bare git working tree; return (repo_top, git_common_dir)."""
    _reject_remote_repo_path(repo_path)
    expanded = Path(os.path.expanduser(repo_path.strip()))
    if not expanded.exists() or not expanded.is_dir():
        raise ValidationError(
            f"Repository directory does not exist: {repo_path}",
            details={"reason": "repo_not_found", "path": repo_path},
        )
    repo_resolved = expanded.resolve(strict=True)
    rp_res = _run_git(
        ["rev-parse", "--is-inside-work-tree", "--show-toplevel", "--git-common-dir"],
        cwd=repo_resolved,
    )
    rp_lines = rp_res.stdout.splitlines() if rp_res.returncode == 0 else []
    if len(rp_lines) != 3 or rp_lines[0].strip() != "true" or not rp_lines[1].strip() or not rp_lines[2].strip():
        raise ValidationError(
            f"Path is not a local git working tree: {repo_resolved}",
            details={"reason": "not_git_repo", "path": str(repo_resolved)},
        )
    repo_top = Path(rp_lines[1].strip()).resolve(strict=True)
    raw_common = Path(rp_lines[2].strip())
    if not raw_common.is_absolute():
        raw_common = repo_resolved / raw_common
    git_common_dir = raw_common.resolve(strict=True)
    return repo_top, git_common_dir


def _validate_destination_path(
    dest_path: str,
    *,
    repo_top: Path,
    git_common_dir: Path,
    state_dir: Path,
) -> Path:
    """Validate and canonicalize worktree destination; reject traversal, symlinks, and repo/state overlap."""
    if not isinstance(dest_path, str) or not dest_path.strip():
        raise ValidationError("worktree path must be a non-empty string")
    if "\x00" in dest_path:
        raise ValidationError("worktree path must not contain NUL bytes")
    expanded = os.path.expanduser(dest_path.strip())
    if ".." in Path(expanded).parts:
        raise ValidationError(
            "Worktree destination path must not contain '..' traversal segments",
            details={"reason": "path_traversal", "path": dest_path},
        )
    abs_str = os.path.abspath(expanded)
    abs_path = Path(abs_str)

    # Walk all existing path prefixes and refuse any non-OS-alias symlink component.
    parts = abs_path.parts
    cur = Path(parts[0])
    for part in parts[1:]:
        cur = cur / part
        if os.path.lexists(str(cur)):
            if os.path.islink(str(cur)) and not _is_darwin_system_alias(cur):
                raise SafetyError(
                    f"Refused symlink component in worktree destination path: {cur}",
                    details={"reason": "symlink_escape", "path": dest_path, "symlink": str(cur)},
                )

    # Canonicalize via nearest existing ancestor + remaining tail components.
    tail: list[str] = []
    probe = abs_path
    while not os.path.exists(str(probe)):
        if probe.parent == probe:
            break
        tail.append(probe.name)
        probe = probe.parent
    resolved_ancestor = probe.resolve(strict=True)
    dest_canonical = resolved_ancestor.joinpath(*reversed(tail)) if tail else resolved_ancestor

    if os.path.lexists(str(abs_path)):
        if not abs_path.is_dir():
            raise ValidationError(
                f"Worktree destination already exists and is not a directory: {dest_canonical}",
                details={"reason": "destination_exists", "path": str(dest_canonical)},
            )
        if any(abs_path.iterdir()):
            raise ConflictError(
                f"Worktree destination directory is not empty: {dest_canonical}",
                details={"reason": "destination_not_empty", "path": str(dest_canonical)},
            )

    if dest_canonical == repo_top or dest_canonical.is_relative_to(repo_top):
        raise ValidationError(
            "Worktree destination must not be inside the source repository",
            details={
                "reason": "inside_source_repo",
                "repo_root": str(repo_top),
                "path": str(dest_canonical),
            },
        )
    if repo_top.is_relative_to(dest_canonical):
        raise ValidationError(
            "Worktree destination must not be an ancestor of the source repository",
            details={
                "reason": "ancestor_of_source_repo",
                "repo_root": str(repo_top),
                "path": str(dest_canonical),
            },
        )
    if dest_canonical == git_common_dir or dest_canonical.is_relative_to(git_common_dir):
        raise ValidationError(
            "Worktree destination must not be inside the git metadata directory",
            details={"reason": "inside_git_dir", "path": str(dest_canonical)},
        )
    state_resolved = state_dir.resolve()
    if (
        dest_canonical == state_resolved
        or dest_canonical.is_relative_to(state_resolved)
        or state_resolved.is_relative_to(dest_canonical)
    ):
        raise ValidationError(
            "Worktree destination must not overlap the mao state directory",
            details={"reason": "inside_state_dir", "path": str(dest_canonical)},
        )
    return dest_canonical


def _list_git_worktrees(repo_top: Path) -> list[dict[str, str | None]]:
    res = _run_git(["worktree", "list", "--porcelain"], cwd=repo_top)
    if res.returncode != 0:
        raise MaoError(
            f"Failed to list git worktrees: {res.stderr.strip()}",
            details={"reason": "git_worktree_list_failed"},
        )
    entries: list[dict[str, str | None]] = []
    current: dict[str, str | None] = {}
    for line in res.stdout.splitlines():
        if not line.strip():
            if current:
                entries.append(current)
                current = {}
            continue
        key, _, val = line.partition(" ")
        if key == "worktree":
            if current:
                entries.append(current)
            raw_wt = Path(val.strip())
            try:
                norm_wt = str(raw_wt.resolve(strict=False))
            except OSError:
                norm_wt = str(raw_wt)
            current = {"path": norm_wt, "branch": None, "head": None}
        elif key == "branch":
            current["branch"] = val.strip()
        elif key == "HEAD":
            current["head"] = val.strip()
    if current:
        entries.append(current)
    return entries


def _validate_ref_token(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    cleaned = value.strip()
    if "\x00" in cleaned or cleaned.startswith("-"):
        raise ValidationError(
            f"Invalid {field_name}: must not contain NUL bytes or start with '-'",
            details={field_name: cleaned},
        )
    return cleaned


def _validate_branch_and_base(
    repo_top: Path,
    *,
    branch: str,
    base_ref: str,
    existing_branch: bool,
    dest_canonical: Path,
) -> tuple[str, str, str]:
    clean_branch = _validate_ref_token(branch, "branch")
    clean_base = _validate_ref_token(base_ref, "base_ref")

    fmt = _run_git(["check-ref-format", "--branch", clean_branch], cwd=repo_top)
    if fmt.returncode != 0:
        raise ValidationError(
            f"Invalid git branch name: {clean_branch!r}",
            details={"reason": "invalid_branch", "branch": clean_branch},
        )

    git_wts = _list_git_worktrees(repo_top)
    target_ref = f"refs/heads/{clean_branch}"
    for wt in git_wts:
        if wt.get("branch") == target_ref:
            raise ConflictError(
                f"Branch {clean_branch!r} is already checked out at {wt['path']}",
                details={
                    "reason": "branch_already_checked_out",
                    "branch": clean_branch,
                    "worktree_path": wt["path"],
                },
            )
        wt_existing_path = wt.get("path")
        if wt_existing_path is not None and _paths_overlap(dest_canonical, Path(wt_existing_path)):
            reason = (
                "worktree_path_in_use"
                if wt_existing_path == str(dest_canonical)
                else "worktree_path_overlap"
            )
            raise ConflictError(
                f"Destination path {dest_canonical} overlaps existing git worktree {wt_existing_path}",
                details={
                    "reason": reason,
                    "path": str(dest_canonical),
                    "overlapping_path": wt_existing_path,
                },
            )

    exists_res = _run_git(["show-ref", "--verify", "--quiet", target_ref], cwd=repo_top)
    branch_exists = exists_res.returncode == 0
    if existing_branch:
        if not branch_exists:
            raise NotFoundError(
                f"Branch {clean_branch!r} does not exist in repository {repo_top}",
                details={"reason": "branch_not_found", "branch": clean_branch},
            )
        rev_res = _run_git(["rev-parse", "--verify", f"{target_ref}^{{commit}}"], cwd=repo_top)
        if rev_res.returncode != 0 or not rev_res.stdout.strip():
            raise ValidationError(
                f"Branch {clean_branch!r} does not resolve to a valid commit",
                details={"reason": "invalid_base_ref", "branch": clean_branch},
            )
        return clean_branch, clean_branch, rev_res.stdout.strip()

    if branch_exists:
        raise ConflictError(
            f"Branch {clean_branch!r} already exists; pick a new branch name or pass --existing-branch",
            details={"reason": "branch_exists", "branch": clean_branch},
        )

    base_res = _run_git(["rev-parse", "--verify", f"{clean_base}^{{commit}}"], cwd=repo_top)
    if base_res.returncode != 0 or not base_res.stdout.strip():
        raise ValidationError(
            f"Base ref {clean_base!r} does not resolve to a valid commit in {repo_top}",
            details={"reason": "invalid_base_ref", "base_ref": clean_base},
        )
    return clean_branch, clean_base, base_res.stdout.strip()


def _build_owner_key(
    *,
    task_id: str | None,
    dispatch_id: str | None,
    principal_id: str | None,
) -> str:
    return json.dumps(
        {"task_id": task_id, "dispatch_id": dispatch_id, "principal_id": principal_id},
        sort_keys=True,
        separators=(",", ":"),
    )


def _deserialize_claim(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "claim_id": row["claim_id"],
        "worktree_id": row["worktree_id"],
        "owner_task_id": row["owner_task_id"],
        "owner_dispatch_id": row["owner_dispatch_id"],
        "owner_principal_id": row["owner_principal_id"],
        "owner_key": row["owner_key"],
        "status": row["status"],
        "claimed_at": row["claimed_at"],
        "released_at": row["released_at"],
        "release_reason": row["release_reason"],
    }


_HIDDEN_INDEX_PREFIX = "HH "


def _hidden_index_changes(wt_path: Path, *, worktree_id: str) -> list[str]:
    """W4: Detect local edits concealed from porcelain by assume-unchanged / skip-worktree.

    `git status` trusts these index flags, so a flagged tracked file can hold local-only bytes that
    porcelain never reports. Verify each flagged entry against its index blob and executable mode.
    Report entries that differ or cannot be verified as hidden changes.
    """
    tags_res = _run_git(["ls-files", "-v", "-z"], cwd=wt_path)
    if tags_res.returncode != 0:
        raise MaoError(
            f"Failed to inspect git index flags in worktree {wt_path}: {tags_res.stderr.strip()}",
            details={"reason": "git_ls_files_failed", "worktree_id": worktree_id},
        )
    flagged: list[str] = []
    for entry in tags_res.stdout.split("\0"):
        if not entry:
            continue
        tag, sep, rel = entry.partition(" ")
        if not sep or len(tag) != 1 or not rel:
            continue
        # Uppercase S = skip-worktree; any lowercase tag = assume-unchanged (git ls-files -v).
        if tag == "S" or tag.islower():
            flagged.append(rel)
    if not flagged:
        return []

    stage_res = _run_git(["ls-files", "-s", "-z"], cwd=wt_path)
    if stage_res.returncode != 0:
        return [f"{_HIDDEN_INDEX_PREFIX}{rel}" for rel in flagged]
    filemode_res = _run_git(["config", "--type=bool", "--default=true", "--get", "core.filemode"], cwd=wt_path)
    filemode = filemode_res.stdout.strip()
    if filemode_res.returncode != 0 or filemode not in ("true", "false"):
        return [f"{_HIDDEN_INDEX_PREFIX}{rel}" for rel in flagged]
    index_entries: dict[str, tuple[str, str]] = {}
    for entry in stage_res.stdout.split("\0"):
        if not entry or "\t" not in entry:
            continue
        meta, _, rel = entry.partition("\t")
        parts = meta.split()
        if len(parts) >= 2:
            index_entries[rel] = (parts[0], parts[1])

    hidden: list[str] = []
    to_hash: list[str] = []
    for rel in flagged:
        meta = index_entries.get(rel)
        if meta is None or meta[0] not in ("100644", "100755"):
            hidden.append(rel)
            continue
        try:
            mode = (wt_path / rel).lstat().st_mode
        except OSError:
            hidden.append(rel)
            continue
        if not stat.S_ISREG(mode) or (
            filemode == "true" and bool(mode & stat.S_IXUSR) != (meta[0] == "100755")
        ):
            hidden.append(rel)
            continue
        to_hash.append(rel)
    if to_hash:
        hash_res = _run_git(["hash-object", "--", *to_hash], cwd=wt_path)
        hashes = hash_res.stdout.splitlines() if hash_res.returncode == 0 else []
        if len(hashes) != len(to_hash):
            hidden.extend(to_hash)
        else:
            for rel, digest in zip(to_hash, hashes):
                if digest.strip() != index_entries[rel][1]:
                    hidden.append(rel)
    return [f"{_HIDDEN_INDEX_PREFIX}{rel}" for rel in hidden]


def _inspect_worktree_dirty(wt_path: Path, *, worktree_id: str) -> tuple[list[str], int]:
    """Return (dirty_ignored_and_hidden_lines, ignored_count) for a worktree checkout."""
    status_res = _run_git(
        ["status", "--porcelain", "--untracked-files=all", "--ignored"], cwd=wt_path
    )
    if status_res.returncode != 0:
        raise MaoError(
            f"Failed to inspect git status in worktree {wt_path}: {status_res.stderr.strip()}",
            details={"reason": "git_status_failed", "worktree_id": worktree_id},
        )
    lines = [line for line in status_res.stdout.splitlines() if line.strip()]
    ignored_count = sum(1 for line in lines if line.startswith("!! "))
    # W4: assume-unchanged / skip-worktree hide tracked edits from porcelain; verify them separately.
    lines.extend(_hidden_index_changes(wt_path, worktree_id=worktree_id))
    return lines, ignored_count


class _WorktreeOperationLock:
    """W2/W5: Exclusive per-worktree operation lock held across an entire Git create/remove/reconcile.

    The lock is a kernel advisory lock on a file under the state directory, so it is released
    automatically if the holding process crashes. That lets `reconcile` distinguish a live
    in-flight operation (lock held -> refuse) from an interrupted one (lock free -> recover).
    """

    def __init__(self, store: MaoStore, worktree_id: str, *, operation: str) -> None:
        self._path = Path(store.state_dir) / "locks" / f"worktree-{worktree_id}.lock"
        self._worktree_id = worktree_id
        self._operation = operation
        self._fd: int | None = None

    def __enter__(self) -> "_WorktreeOperationLock":
        ensure_private_dir(self._path.parent, reject_symlink=True)
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(str(self._path), flags, 0o600)
        try:
            if _fcntl is not None:
                _fcntl.flock(fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            elif _msvcrt is not None:  # pragma: no cover - Windows only
                _msvcrt.locking(fd, _msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            os.close(fd)
            raise ConflictError(
                f"Worktree {self._worktree_id!r} has a live in-progress operation; "
                "wait for it to finish before retrying",
                details={
                    "reason": "worktree_operation_in_progress",
                    "worktree_id": self._worktree_id,
                    "operation": self._operation,
                },
            ) from exc
        try:
            os.ftruncate(fd, 0)
            os.write(fd, json.dumps({"pid": os.getpid(), "op": self._operation}).encode("utf-8"))
        except OSError:
            pass
        self._fd = fd
        return self

    def __exit__(self, *exc_info: Any) -> None:
        fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            if _fcntl is not None:
                _fcntl.flock(fd, _fcntl.LOCK_UN)
            elif _msvcrt is not None:  # pragma: no cover - Windows only
                _msvcrt.locking(fd, _msvcrt.LK_UNLCK, 1)
        except OSError:
            pass
        finally:
            os.close(fd)


def _resolve_git_path(raw: str, *, base: Path) -> Path:
    candidate = Path(raw.strip())
    if not candidate.is_absolute():
        candidate = base / candidate
    return candidate.resolve(strict=True)


def verify_worktree_identity(
    wt_row: sqlite3.Row | dict[str, Any],
    *,
    require_branch_match: bool = True,
) -> dict[str, Any]:
    """Revalidate no-follow path, inode, Git registration, common directory, and branch."""
    wt_id = str(wt_row["worktree_id"])
    wt_path_str = str(wt_row["worktree_path"])
    wt_path = Path(wt_path_str)
    repo_root = Path(str(wt_row["repo_root"]))
    expected_common = Path(str(wt_row["git_common_dir"]))
    expected_branch = str(wt_row["branch"])

    sym = _find_symlink_component(wt_path)
    if sym is not None:
        raise SafetyError(
            f"Refused symlink component in registered worktree path: {sym}",
            details={
                "reason": "symlink_escape",
                "worktree_id": wt_id,
                "path": wt_path_str,
                "symlink": str(sym),
            },
        )
    try:
        st = os.lstat(wt_path_str)
    except FileNotFoundError as exc:
        raise ConflictError(
            f"Worktree directory no longer exists on disk: {wt_path_str}",
            details={"reason": "worktree_missing", "worktree_id": wt_id, "path": wt_path_str},
        ) from exc
    except OSError as exc:
        raise SafetyError(
            f"Cannot stat worktree directory {wt_path_str}: {exc}",
            details={"reason": "worktree_unreadable", "worktree_id": wt_id, "path": wt_path_str},
        ) from exc
    if not stat.S_ISDIR(st.st_mode):
        raise SafetyError(
            f"Registered worktree path is not a directory: {wt_path_str}",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id, "path": wt_path_str},
        )

    wt_resolved = wt_path.resolve(strict=True)
    repo_resolved = repo_root.resolve(strict=True)
    common_resolved = expected_common.resolve(strict=True)

    dot_git = wt_path / ".git"
    try:
        dot_git_st = os.lstat(str(dot_git))
    except OSError as exc:
        raise SafetyError(
            f"Registered worktree {wt_id!r} is missing its .git link file",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id, "path": wt_path_str},
        ) from exc
    if not stat.S_ISREG(dot_git_st.st_mode) or wt_resolved == repo_resolved:
        raise SafetyError(
            f"Path {wt_path_str} is not an isolated linked git worktree",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id, "path": wt_path_str},
        )

    rp_res = _run_git(
        ["rev-parse", "--is-inside-work-tree", "--show-toplevel", "--git-common-dir"],
        cwd=wt_resolved,
    )
    rp_lines = rp_res.stdout.splitlines() if rp_res.returncode == 0 else []
    if len(rp_lines) != 3 or rp_lines[0].strip() != "true" or not rp_lines[1].strip() or not rp_lines[2].strip():
        raise SafetyError(
            f"Registered worktree {wt_id!r} is no longer a valid git working tree",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        )
    actual_top = Path(rp_lines[1].strip()).resolve(strict=True)
    if actual_top != wt_resolved:
        raise SafetyError(
            f"Worktree {wt_id!r} top-level mismatch: expected {wt_resolved}, got {actual_top}",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        )
    raw_common = Path(rp_lines[2].strip())
    if not raw_common.is_absolute():
        raw_common = wt_resolved / raw_common
    actual_common = raw_common.resolve(strict=True)
    if actual_common != common_resolved:
        raise SafetyError(
            f"Worktree {wt_id!r} belongs to a different git repository ({actual_common} != {common_resolved})",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        )

    git_wts = _list_git_worktrees(repo_resolved)
    matched = next((w for w in git_wts if w.get("path") == str(wt_resolved)), None)
    if matched is None:
        raise ConflictError(
            f"Worktree {wt_id!r} at {wt_resolved} is not registered in git worktree list",
            details={"reason": "worktree_unregistered", "worktree_id": wt_id, "path": str(wt_resolved)},
        )

    # W3: Verify the per-worktree administrative directory this checkout ACTUALLY uses. A copied or
    # rewritten `.git` link file can point a directory at another worktree's index and HEAD while
    # `git worktree list` (which reads each admin dir's own back-pointer) still reports the original
    # registration. Require: admin dir lives under <common>/worktrees/, and its `gitdir` back-pointer
    # names exactly this checkout's `.git` file.
    gitdir_res = _run_git(["rev-parse", "--git-dir"], cwd=wt_resolved)
    if gitdir_res.returncode != 0 or not gitdir_res.stdout.strip():
        raise SafetyError(
            f"Could not resolve per-worktree git directory for worktree {wt_id!r}",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        )
    try:
        actual_git_dir = _resolve_git_path(gitdir_res.stdout, base=wt_resolved)
    except OSError as exc:
        raise SafetyError(
            f"Per-worktree git directory for {wt_id!r} is missing",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        ) from exc
    if actual_git_dir.parent != common_resolved / "worktrees":
        raise SafetyError(
            f"Worktree {wt_id!r} does not use a linked-worktree admin directory of its repository",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        )
    try:
        gitdir_file = actual_git_dir / "gitdir"
        back_fd = open_regular_nofollow(gitdir_file, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0))
        back_raw = read_bounded_utf8_fd(back_fd, max_bytes=MAX_RECEIPT_FILE_BYTES, path=gitdir_file)
        back_pointer = _resolve_git_path(back_raw, base=actual_git_dir)
        own_link = dot_git.resolve(strict=True)
    except (OSError, ValidationError) as exc:
        raise SafetyError(
            f"Worktree {wt_id!r} admin directory back-pointer is unreadable",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        ) from exc
    if back_pointer != own_link:
        raise SafetyError(
            f"Worktree {wt_id!r} shares another checkout's git index/HEAD "
            f"(admin dir {actual_git_dir.name!r} belongs to {back_pointer.parent})",
            details={
                "reason": "worktree_identity_mismatch",
                "worktree_id": wt_id,
                "admin_dir": actual_git_dir.name,
            },
        )

    # W3: Branch identity comes from the checkout's actual symbolic HEAD, not a path lookup.
    head_res = _run_git(["symbolic-ref", "-q", "HEAD"], cwd=wt_resolved)
    raw_branch = head_res.stdout.strip() if head_res.returncode == 0 else None
    actual_branch = (
        raw_branch[len("refs/heads/") :]
        if isinstance(raw_branch, str) and raw_branch.startswith("refs/heads/")
        else None
    )
    listed_branch = matched.get("branch")
    if listed_branch is not None and raw_branch is not None and listed_branch != raw_branch:
        raise SafetyError(
            f"Worktree {wt_id!r} symbolic HEAD {raw_branch!r} disagrees with its registration {listed_branch!r}",
            details={"reason": "worktree_identity_mismatch", "worktree_id": wt_id},
        )
    if require_branch_match and actual_branch != expected_branch:
        raise ConflictError(
            f"Worktree {wt_id!r} branch mismatch: expected {expected_branch!r}, found {actual_branch!r}",
            details={
                "reason": "worktree_branch_mismatch",
                "worktree_id": wt_id,
                "expected_branch": expected_branch,
                "actual_branch": actual_branch,
            },
        )

    return {
        "worktree_id": wt_id,
        "path": str(wt_resolved),
        "dev": int(st.st_dev),
        "ino": int(st.st_ino),
        "actual_branch": actual_branch,
    }


def _assert_bound_worker_exited(
    conn: sqlite3.Connection,
    claim_row: sqlite3.Row,
    *,
    worktree_id: str,
) -> None:
    """W1: Enforce worker liveness and termination checks on EVERY bound claim release."""
    bound_disp = claim_row["owner_dispatch_id"]
    if bound_disp is None:
        return
    wrow = conn.execute("SELECT * FROM workers WHERE dispatch_id = ?", (bound_disp,)).fetchone()
    _assert_worker_row_exited(wrow, worktree_id=worktree_id)


def _assert_worker_row_exited(
    wrow: sqlite3.Row | None,
    *,
    worktree_id: str,
) -> None:
    if wrow is None:
        return
    worker = _deserialize_worker(wrow)
    if (
        worker["status"] not in ACTIVE_WORKER_STATUSES
        and not worker.get("termination_pending")
        and worker.get("exit_confirmed_at") is not None
    ):
        leader_alive = False
        pgid_alive = False
        group_alive = False
    else:
        proc_info = inspect_worker_process(
            worker.get("pid"),
            worker.get("pgid"),
            expected_start_token=worker.get("process_start_token"),
        )
        leader_alive = bool(proc_info["leader_alive"])
        pgid_alive = bool(proc_info["pgid_alive"])
        group_alive = bool(proc_info["group_alive"])

    sup_alive = is_pid_alive(worker.get("supervisor_pid"))
    liveness = compute_worker_liveness(
        worker,
        pid_alive=leader_alive,
        sup_alive=sup_alive,
        pgid_alive=pgid_alive,
    )
    if (
        worker["status"] in ACTIVE_WORKER_STATUSES
        or worker.get("termination_pending")
        or group_alive
        or liveness == "live"
    ):
        raise ConflictError(
            f"Cannot release worktree {worktree_id!r}: bound worker {worker['worker_id']!r} "
            f"is still live or terminating (status={worker['status']!r}, liveness={liveness!r})",
            details={
                "reason": "bound_worker_live",
                "worktree_id": worktree_id,
                "worker_id": worker["worker_id"],
                "worker_status": worker["status"],
                "liveness": liveness,
                "termination_pending": bool(worker.get("termination_pending")),
                "pid_alive": leader_alive,
                "pgid_alive": pgid_alive,
            },
        )
    if liveness != "exited":
        raise ConflictError(
            f"Cannot release worktree {worktree_id!r}: bound worker {worker['worker_id']!r} "
            f"exit is {liveness!r}; uncertain writers remain fenced",
            details={
                "reason": "bound_worker_unverifiable",
                "worktree_id": worktree_id,
                "worker_id": worker["worker_id"],
                "worker_status": worker["status"],
                "liveness": liveness,
            },
        )


def _hydrate_worktree_conn(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    wt_id = row["worktree_id"]
    active_row = conn.execute(
        "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status = 'active' "
        "ORDER BY claim_id DESC LIMIT 1",
        (wt_id,),
    ).fetchone()
    stale_row = conn.execute(
        "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status = 'stale' "
        "ORDER BY claim_id DESC LIMIT 1",
        (wt_id,),
    ).fetchone()
    active_claim = _deserialize_claim(active_row) if active_row is not None else None
    stale_claim = _deserialize_claim(stale_row) if stale_row is not None else None

    owner_worker_status: str | None = None
    ref_claim = active_claim or stale_claim
    if ref_claim is not None and ref_claim["owner_dispatch_id"] is not None:
        wrow = conn.execute(
            "SELECT status FROM workers WHERE dispatch_id = ?",
            (ref_claim["owner_dispatch_id"],),
        ).fetchone()
        if wrow is not None:
            owner_worker_status = wrow["status"]

    path_exists = _is_real_dir_nofollow(row["worktree_path"])
    return {
        "worktree_id": wt_id,
        "repo_root": row["repo_root"],
        "git_common_dir": row["git_common_dir"],
        "worktree_path": row["worktree_path"],
        "branch": row["branch"],
        "base_ref": row["base_ref"],
        "base_commit": row["base_commit"],
        "host": row["host"],
        "status": row["status"],
        "reconcile_required": row["status"] in ("creating", "removing", "reconcile_needed"),
        "retained": bool(row["retained"]),
        "retain_reason": row["retain_reason"],
        "path_exists": path_exists,
        "active_claim": active_claim,
        "stale_claim": stale_claim,
        "owner_worker_status": owner_worker_status,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "removed_at": row["removed_at"],
    }


def create_worktree(
    store: MaoStore,
    *,
    repo_path: str,
    dest_path: str,
    branch: str,
    base_ref: str = "HEAD",
    existing_branch: bool = False,
    worktree_id: str | None = None,
    host: str = "local",
) -> dict[str, Any]:
    """Create an isolated local git worktree and register it in SQLite."""
    _coordinator_only()
    if host != "local":
        raise ValidationError(
            "Worktrees are supported on local git repositories only (remote SSH hosts are not supported)",
            details={"reason": "remote_not_supported", "host": host},
        )
    if worktree_id is not None:
        wt_id = identifier(worktree_id, "worktree_id")
    else:
        wt_id = f"wt-{secrets.token_hex(6)}"

    repo_top, git_common_dir = _validate_local_git_repo(repo_path)
    dest_canonical = _validate_destination_path(
        dest_path,
        repo_top=repo_top,
        git_common_dir=git_common_dir,
        state_dir=store.state_dir,
    )
    clean_branch, clean_base, base_commit = _validate_branch_and_base(
        repo_top,
        branch=branch,
        base_ref=base_ref,
        existing_branch=existing_branch,
        dest_canonical=dest_canonical,
    )

    # W2/W5: Hold the per-worktree operation lock across the 'creating' intent, the Git command,
    # any compensation, and the final transition so reconcile can never act on a live create.
    with _WorktreeOperationLock(store, wt_id, operation="create"):
        return _create_worktree_locked(
            store,
            wt_id=wt_id,
            repo_top=repo_top,
            git_common_dir=git_common_dir,
            dest_canonical=dest_canonical,
            clean_branch=clean_branch,
            clean_base=clean_base,
            base_commit=base_commit,
            existing_branch=existing_branch,
        )


def _create_worktree_locked(
    store: MaoStore,
    *,
    wt_id: str,
    repo_top: Path,
    git_common_dir: Path,
    dest_canonical: Path,
    clean_branch: str,
    clean_base: str,
    base_commit: str,
    existing_branch: bool,
) -> dict[str, Any]:
    """Body of create_worktree; the caller holds the per-worktree operation lock."""
    # W3 + W5: Persist 'creating' intent inside BEGIN IMMEDIATE BEFORE touching Git.
    now = utc_now_iso()
    with store._connect(write=True) as conn:
        if conn.execute("SELECT 1 FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone():
            raise ConflictError(f"Worktree ID already exists: {wt_id!r}", details={"worktree_id": wt_id})
        store._assert_no_workspace_overlap_conn(conn, "local", str(dest_canonical))
        existing_rows = conn.execute(
            "SELECT worktree_id, worktree_path FROM worktrees WHERE status != 'removed'"
        ).fetchall()
        for erow in existing_rows:
            existing_p = Path(erow["worktree_path"])
            if _paths_overlap(dest_canonical, existing_p):
                reason = (
                    "worktree_path_in_use"
                    if existing_p == dest_canonical
                    else "worktree_path_overlap"
                )
                raise ConflictError(
                    f"Worktree destination {dest_canonical} overlaps registered worktree "
                    f"{erow['worktree_id']!r} ({existing_p})",
                    details={
                        "reason": reason,
                        "path": str(dest_canonical),
                        "overlapping_worktree_id": erow["worktree_id"],
                        "overlapping_path": str(existing_p),
                    },
                )
        try:
            conn.execute(
                "INSERT INTO worktrees "
                "(worktree_id, repo_root, git_common_dir, worktree_path, branch, base_ref, base_commit, "
                "host, status, retained, retain_reason, created_at, updated_at, removed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 'local', 'creating', 0, '', ?, ?, NULL)",
                (
                    wt_id,
                    str(repo_top),
                    str(git_common_dir),
                    str(dest_canonical),
                    clean_branch,
                    clean_base,
                    base_commit,
                    now,
                    now,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise ConflictError(
                f"Active worktree already registered at {dest_canonical} or ID {wt_id!r}",
                details={"reason": "worktree_path_in_use", "path": str(dest_canonical)},
            ) from exc

    def _compensate_failed_create(failure_exc: BaseException, *, returncode: int | None = None) -> None:
        """Inspect actual Git state after create failure/timeout; clean only clean checkouts or mark reconcile_needed."""
        try:
            git_wts_after = _list_git_worktrees(repo_top)
            in_git = any(w.get("path") == str(dest_canonical) for w in git_wts_after)
        except Exception:
            in_git = True
        on_disk = os.path.lexists(str(dest_canonical))

        cleaned_up = not in_git and not on_disk
        preserved_dirty = False
        if in_git or on_disk:
            is_dirty = False
            if on_disk and _is_real_dir_nofollow(str(dest_canonical)) and (dest_canonical / ".git").is_file():
                try:
                    dirty_lines, _ = _inspect_worktree_dirty(dest_canonical, worktree_id=wt_id)
                    is_dirty = bool(dirty_lines)
                except Exception:
                    is_dirty = True
            if is_dirty:
                preserved_dirty = True
            elif in_git:
                try:
                    rm_clean = _run_git(["worktree", "remove", "--", str(dest_canonical)], cwd=repo_top)
                    if rm_clean.returncode == 0:
                        git_wts_check = _list_git_worktrees(repo_top)
                        in_git = any(w.get("path") == str(dest_canonical) for w in git_wts_check)
                        on_disk = os.path.lexists(str(dest_canonical))
                        cleaned_up = not in_git and not on_disk
                except Exception:
                    cleaned_up = False

        if cleaned_up:
            try:
                with store._connect(write=True) as conn:
                    conn.execute(
                        "DELETE FROM worktrees WHERE worktree_id = ? AND status = 'creating'",
                        (wt_id,),
                    )
            except Exception:
                pass
            if isinstance(failure_exc, MaoError):
                failure_exc.details["cleaned_up"] = True
                raise failure_exc
            raise MaoError(
                f"git worktree add failed: {failure_exc}",
                details={
                    "reason": "git_worktree_add_failed",
                    "returncode": returncode,
                    "cleaned_up": True,
                },
            ) from failure_exc

        # Partial creation remains (e.g. post-checkout hook failed leaving directory or dirty files):
        # persist recoverable 'reconcile_needed' state instead of letting Git and SQLite diverge.
        try:
            with store._connect(write=True) as conn:
                conn.execute(
                    "UPDATE worktrees SET status = 'reconcile_needed', updated_at = ? "
                    "WHERE worktree_id = ? AND status = 'creating'",
                    (dispatch_timestamp(), wt_id),
                )
        except Exception:
            pass
        raise MaoError(
            f"git worktree add left partial state for {wt_id!r}; marked 'reconcile_needed' "
            f"(in_git={in_git}, on_disk={on_disk}, preserved_dirty={preserved_dirty}): {failure_exc}",
            details={
                "reason": "git_worktree_add_partial",
                "worktree_id": wt_id,
                "status": "reconcile_needed",
                "reconcile_required": True,
                "in_git": in_git,
                "on_disk": on_disk,
                "preserved_dirty": preserved_dirty,
                "returncode": returncode,
            },
        ) from failure_exc

    try:
        dest_canonical.parent.mkdir(parents=True, exist_ok=True)
        # Re-verify parent wasn't swapped to a symlink right before git invocation.
        if os.path.islink(str(dest_canonical.parent)) and not _is_darwin_system_alias(dest_canonical.parent):
            raise SafetyError(
                f"Refused symlink parent directory: {dest_canonical.parent}",
                details={"reason": "symlink_escape", "path": str(dest_canonical.parent)},
            )

        if existing_branch:
            git_args = ["worktree", "add", "--", str(dest_canonical), clean_branch]
        else:
            git_args = ["worktree", "add", "-b", clean_branch, "--", str(dest_canonical), base_commit]

        add_res = _run_git(git_args, cwd=repo_top)
        if add_res.returncode != 0:
            err_msg = add_res.stderr.strip() or add_res.stdout.strip()
            _compensate_failed_create(
                MaoError(
                    f"git worktree add failed: {err_msg}",
                    details={"reason": "git_worktree_add_failed", "returncode": add_res.returncode},
                ),
                returncode=add_res.returncode,
            )
    except SafetyError:
        with store._connect(write=True) as conn:
            conn.execute(
                "DELETE FROM worktrees WHERE worktree_id = ? AND status = 'creating'",
                (wt_id,),
            )
        raise
    except MaoError as exc:
        if exc.details.get("reason") in ("git_worktree_add_failed", "git_worktree_add_partial"):
            raise
        _compensate_failed_create(exc)
    except BaseException as exc:
        _compensate_failed_create(exc)

    observed_status: str | None = None
    try:
        done_now = dispatch_timestamp()
        with store._connect(write=True) as conn:
            cur = conn.execute(
                "UPDATE worktrees SET status = 'active', updated_at = ? "
                "WHERE worktree_id = ? AND status = 'creating'",
                (done_now, wt_id),
            )
            row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
            if cur.rowcount == 1 and row is not None:
                return _hydrate_worktree_conn(conn, row)
            observed_status = str(row["status"]) if row is not None else None
    except BaseException as exc:
        _compensate_failed_create(exc)
        raise  # pragma: no cover
    # W5: The final transition matched zero rows: never report success for a row we do not own.
    # The Git checkout is preserved untouched for explicit reconciliation.
    raise MaoError(
        f"Worktree {wt_id!r} registry row changed during create (status={observed_status!r}); "
        "Git checkout preserved, run 'mao worktree reconcile'",
        details={
            "reason": "worktree_finalize_conflict",
            "worktree_id": wt_id,
            "observed_status": observed_status,
            "reconcile_required": True,
        },
    )


def get_worktree(store: MaoStore, worktree_id: str) -> dict[str, Any]:
    wt_id = identifier(worktree_id, "worktree_id")
    with store._connect() as conn:
        row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        return _hydrate_worktree_conn(conn, row)


def list_worktrees(
    store: MaoStore,
    *,
    status: str | None = None,
    repo_path: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if status is not None:
        require(status in WORKTREE_STATUSES, f"status must be one of {', '.join(WORKTREE_STATUSES)}")
        clauses.append("status = ?")
        params.append(status)
    if repo_path is not None:
        repo_top, _ = _validate_local_git_repo(repo_path)
        clauses.append("repo_root = ?")
        params.append(str(repo_top))
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with store._connect() as conn:
        rows = conn.execute(
            f"SELECT * FROM worktrees{where} ORDER BY created_at DESC, rowid DESC",
            tuple(params),
        ).fetchall()
        if not rows:
            return []
        wt_ids = [str(r["worktree_id"]) for r in rows]
        active_by_wt: dict[str, dict[str, Any]] = {}
        stale_by_wt: dict[str, dict[str, Any]] = {}
        disp_ids: list[str] = []
        for start in range(0, len(wt_ids), 500):
            chunk = wt_ids[start : start + 500]
            ph = ",".join("?" for _ in chunk)
            for crow in conn.execute(
                f"SELECT * FROM worktree_claims WHERE worktree_id IN ({ph}) "
                "AND status IN ('active', 'stale') ORDER BY claim_id DESC",
                tuple(chunk),
            ).fetchall():
                c_wt = str(crow["worktree_id"])
                c_dict = _deserialize_claim(crow)
                if crow["status"] == "active" and c_wt not in active_by_wt:
                    active_by_wt[c_wt] = c_dict
                    if c_dict["owner_dispatch_id"] is not None:
                        disp_ids.append(c_dict["owner_dispatch_id"])
                elif crow["status"] == "stale" and c_wt not in stale_by_wt:
                    stale_by_wt[c_wt] = c_dict
                    if c_dict["owner_dispatch_id"] is not None:
                        disp_ids.append(c_dict["owner_dispatch_id"])
        worker_status_by_disp: dict[str, str] = {}
        unique_disps = list(dict.fromkeys(disp_ids))
        for start in range(0, len(unique_disps), 500):
            chunk = unique_disps[start : start + 500]
            ph = ",".join("?" for _ in chunk)
            for wrow in conn.execute(
                f"SELECT dispatch_id, status FROM workers WHERE dispatch_id IN ({ph})",
                tuple(chunk),
            ).fetchall():
                worker_status_by_disp[str(wrow["dispatch_id"])] = str(wrow["status"])
        results: list[dict[str, Any]] = []
        for row in rows:
            wt_id = str(row["worktree_id"])
            active_claim = active_by_wt.get(wt_id)
            stale_claim = stale_by_wt.get(wt_id)
            ref_claim = active_claim or stale_claim
            owner_worker_status = (
                worker_status_by_disp.get(ref_claim["owner_dispatch_id"])
                if ref_claim is not None and ref_claim["owner_dispatch_id"] is not None
                else None
            )
            results.append(
                {
                    "worktree_id": wt_id,
                    "repo_root": row["repo_root"],
                    "git_common_dir": row["git_common_dir"],
                    "worktree_path": row["worktree_path"],
                    "branch": row["branch"],
                    "base_ref": row["base_ref"],
                    "base_commit": row["base_commit"],
                    "host": row["host"],
                    "status": row["status"],
                    "reconcile_required": row["status"] in ("creating", "removing", "reconcile_needed"),
                    "retained": bool(row["retained"]),
                    "retain_reason": row["retain_reason"],
                    "path_exists": _is_real_dir_nofollow(row["worktree_path"]),
                    "active_claim": active_claim,
                    "stale_claim": stale_claim,
                    "owner_worker_status": owner_worker_status,
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                    "removed_at": row["removed_at"],
                }
            )
        return results


def _validate_owner_args(
    store: MaoStore,
    conn: sqlite3.Connection,
    *,
    task_id: str | None,
    dispatch_id: str | None,
    principal_id: str | None,
) -> tuple[str | None, str | None, str | None, str]:
    clean_task = identifier(task_id, "task_id") if task_id is not None else None
    clean_disp = identifier(dispatch_id, "dispatch_id") if dispatch_id is not None else None
    clean_principal = identifier(principal_id, "principal_id") if principal_id is not None else None
    if clean_task is None and clean_disp is None and clean_principal is None:
        raise ValidationError(
            "Specify at least one writer owner identifier: --task, --dispatch, or --principal"
        )
    if clean_task is not None:
        store._get_task_row(conn, clean_task)
    if clean_disp is not None:
        disp_row = store._get_dispatch_row(conn, clean_disp)
        if clean_task is not None and disp_row["task_id"] != clean_task:
            raise ValidationError(
                f"Dispatch {clean_disp!r} belongs to task {disp_row['task_id']!r}, not {clean_task!r}"
            )
    owner_key = _build_owner_key(
        task_id=clean_task,
        dispatch_id=clean_disp,
        principal_id=clean_principal,
    )
    return clean_task, clean_disp, clean_principal, owner_key


def claim_worktree_conn(
    store: MaoStore,
    conn: sqlite3.Connection,
    worktree_id: str,
    *,
    task_id: str | None = None,
    dispatch_id: str | None = None,
    principal_id: str | None = None,
) -> dict[str, Any]:
    """Atomically claim single-writer ownership inside an active write transaction."""
    wt_id = identifier(worktree_id, "worktree_id")
    wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
    if wt_row is None:
        raise NotFoundError(f"Worktree not found: {wt_id!r}")
    if wt_row["status"] != "active":
        raise ConflictError(
            f"Cannot claim worktree {wt_id!r} in status {wt_row['status']!r}",
            details={"reason": f"worktree_{wt_row['status']}", "worktree_id": wt_id},
        )
    # W3: Revalidate no-follow path, Git registration, common directory, and branch before claiming.
    verify_worktree_identity(wt_row, require_branch_match=True)
    return _insert_worktree_claim_conn(
        store,
        conn,
        wt_row,
        wt_id,
        task_id=task_id,
        dispatch_id=dispatch_id,
        principal_id=principal_id,
    )


def _insert_worktree_claim_conn(
    store: MaoStore,
    conn: sqlite3.Connection,
    wt_row: sqlite3.Row,
    wt_id: str,
    *,
    task_id: str | None = None,
    dispatch_id: str | None = None,
    principal_id: str | None = None,
) -> dict[str, Any]:
    clean_task, clean_disp, clean_principal, owner_key = _validate_owner_args(
        store, conn, task_id=task_id, dispatch_id=dispatch_id, principal_id=principal_id
    )

    stale_claim = conn.execute(
        "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status = 'stale' LIMIT 1",
        (wt_id,),
    ).fetchone()
    if stale_claim is not None:
        raise ConflictError(
            f"Worktree {wt_id!r} has an unresolved stale writer claim (claim_id={stale_claim['claim_id']}); "
            "explicitly release it before claiming (silent stealing is forbidden)",
            details={
                "reason": "stale_claim_present",
                "worktree_id": wt_id,
                "stale_claim": _deserialize_claim(stale_claim),
            },
        )

    active_claim = conn.execute(
        "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status = 'active' LIMIT 1",
        (wt_id,),
    ).fetchone()
    if active_claim is not None:
        if active_claim["owner_key"] == owner_key:
            return dict(_deserialize_claim(active_claim), replayed=True)
        raise ConflictError(
            f"Worktree {wt_id!r} is already claimed by another active writer",
            details={
                "reason": "worktree_already_claimed",
                "worktree_id": wt_id,
                "active_claim": _deserialize_claim(active_claim),
            },
        )

    store._assert_no_workspace_overlap_conn(conn, "local", wt_row["worktree_path"])
    now = utc_now_iso()
    try:
        cur = conn.execute(
            "INSERT INTO worktree_claims "
            "(worktree_id, owner_task_id, owner_dispatch_id, owner_principal_id, owner_key, "
            "status, claimed_at, released_at, release_reason) "
            "VALUES (?, ?, ?, ?, ?, 'active', ?, NULL, '')",
            (wt_id, clean_task, clean_disp, clean_principal, owner_key, now),
        )
    except sqlite3.IntegrityError as exc:
        raise ConflictError(
            f"Worktree {wt_id!r} was claimed concurrently by another writer",
            details={"reason": "worktree_already_claimed", "worktree_id": wt_id},
        ) from exc

    row = conn.execute(
        "SELECT * FROM worktree_claims WHERE claim_id = ?", (cur.lastrowid,)
    ).fetchone()
    assert row is not None
    return dict(_deserialize_claim(row), replayed=False)


def claim_worktree(
    store: MaoStore,
    worktree_id: str,
    *,
    task_id: str | None = None,
    dispatch_id: str | None = None,
    principal_id: str | None = None,
) -> dict[str, Any]:
    """Claim single-writer ownership of a registered local worktree."""
    _coordinator_only()
    wt_id = identifier(worktree_id, "worktree_id")
    # Run Git identity verification outside SQLite's BEGIN IMMEDIATE write lock.
    with store._connect(write=False) as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        if wt_row["status"] != "active":
            raise ConflictError(
                f"Cannot claim worktree {wt_id!r} in status {wt_row['status']!r}",
                details={"reason": f"worktree_{wt_row['status']}", "worktree_id": wt_id},
            )
        wt_snapshot = dict(wt_row)
    verify_worktree_identity(wt_snapshot, require_branch_match=True)

    with store._connect(write=True) as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        if wt_row["status"] != "active":
            raise ConflictError(
                f"Cannot claim worktree {wt_id!r} in status {wt_row['status']!r}",
                details={"reason": f"worktree_{wt_row['status']}", "worktree_id": wt_id},
            )
        if (
            wt_row["worktree_path"] != wt_snapshot["worktree_path"]
            or wt_row["git_common_dir"] != wt_snapshot["git_common_dir"]
            or wt_row["branch"] != wt_snapshot["branch"]
        ):
            raise ConflictError(
                f"Worktree {wt_id!r} changed during identity verification; retry claim",
                details={"reason": "concurrent_modification", "worktree_id": wt_id},
            )
        return _insert_worktree_claim_conn(
            store,
            conn,
            wt_row,
            wt_id,
            task_id=task_id,
            dispatch_id=dispatch_id,
            principal_id=principal_id,
        )


def release_worktree(
    store: MaoStore,
    worktree_id: str,
    *,
    task_id: str | None = None,
    dispatch_id: str | None = None,
    principal_id: str | None = None,
    release_stale: bool = False,
    reason: str = "",
) -> dict[str, Any]:
    """Release an active (matching owner) or explicitly stale worktree claim."""
    _coordinator_only()
    wt_id = identifier(worktree_id, "worktree_id")
    if not isinstance(reason, str):
        raise ValidationError("reason must be a string")
    _reject_secret_text(reason, "reason")

    # Inspect bound worker OS liveness outside SQLite's BEGIN IMMEDIATE write lock.
    with store._connect(write=False) as conn:
        pre_wt = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if pre_wt is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        pre_unreleased = conn.execute(
            "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status IN ('active', 'stale') "
            "ORDER BY claim_id DESC LIMIT 1",
            (wt_id,),
        ).fetchone()
        pre_claim_id = pre_unreleased["claim_id"] if pre_unreleased is not None else None
        pre_bound_disp = pre_unreleased["owner_dispatch_id"] if pre_unreleased is not None else None
        pre_worker_row = (
            conn.execute("SELECT * FROM workers WHERE dispatch_id = ?", (pre_bound_disp,)).fetchone()
            if pre_bound_disp is not None
            else None
        )
    if pre_unreleased is not None:
        _assert_worker_row_exited(pre_worker_row, worktree_id=wt_id)

    with store._connect(write=True) as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")

        unreleased = conn.execute(
            "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status IN ('active', 'stale') "
            "ORDER BY claim_id DESC LIMIT 1",
            (wt_id,),
        ).fetchone()

        if unreleased is None:
            if task_id is not None or dispatch_id is not None or principal_id is not None:
                _, _, _, owner_key = _validate_owner_args(
                    store, conn, task_id=task_id, dispatch_id=dispatch_id, principal_id=principal_id
                )
                last_rel = conn.execute(
                    "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status = 'released' "
                    "ORDER BY claim_id DESC LIMIT 1",
                    (wt_id,),
                ).fetchone()
                if last_rel is not None and last_rel["owner_key"] == owner_key:
                    return dict(_deserialize_claim(last_rel), replayed=True)
            raise NotFoundError(
                f"No active or stale writer claim found on worktree {wt_id!r}",
                details={"reason": "no_active_claim", "worktree_id": wt_id},
            )

        # W1: If the claim or bound worker changed since the lock-free OS check, re-verify or fail fast.
        if unreleased["claim_id"] != pre_claim_id or unreleased["owner_dispatch_id"] != pre_bound_disp:
            _assert_bound_worker_exited(conn, unreleased, worktree_id=wt_id)
        elif pre_bound_disp is not None:
            curr_wrow = conn.execute(
                "SELECT * FROM workers WHERE dispatch_id = ?", (pre_bound_disp,)
            ).fetchone()
            if (
                curr_wrow is None
                if pre_worker_row is None
                else (
                    curr_wrow is None
                    or curr_wrow["status"] != pre_worker_row["status"]
                    or curr_wrow["pid"] != pre_worker_row["pid"]
                    or curr_wrow["pgid"] != pre_worker_row["pgid"]
                    or curr_wrow["termination_pending"] != pre_worker_row["termination_pending"]
                    or curr_wrow["exit_confirmed_at"] != pre_worker_row["exit_confirmed_at"]
                    or curr_wrow["process_start_token"] != pre_worker_row["process_start_token"]
                )
            ):
                _assert_worker_row_exited(curr_wrow, worktree_id=wt_id)

        if release_stale:
            require(bool(reason.strip()), "--reason is required when releasing a stale claim via --stale")
            if unreleased["status"] != "stale":
                # Allow clearing an active claim via --stale ONLY if bound to a worker whose exit is confirmed above.
                bound_disp = unreleased["owner_dispatch_id"]
                has_bound_worker = False
                if bound_disp is not None:
                    wrow = conn.execute(
                        "SELECT 1 FROM workers WHERE dispatch_id = ? AND worktree_claim_id = ?",
                        (bound_disp, unreleased["claim_id"]),
                    ).fetchone()
                    has_bound_worker = wrow is not None
                if not has_bound_worker:
                    raise ConflictError(
                        f"Worktree {wt_id!r} claim {unreleased['claim_id']} is still active (not stale); "
                        "release with the matching owner or mark stale after confirming writer exit",
                        details={
                            "reason": "claim_not_stale",
                            "worktree_id": wt_id,
                            "active_claim": _deserialize_claim(unreleased),
                        },
                    )
        else:
            _, _, _, owner_key = _validate_owner_args(
                store, conn, task_id=task_id, dispatch_id=dispatch_id, principal_id=principal_id
            )
            if unreleased["owner_key"] != owner_key:
                raise ConflictError(
                    f"Owner mismatch: cannot release worktree {wt_id!r} claimed by another writer",
                    details={
                        "reason": "owner_mismatch",
                        "worktree_id": wt_id,
                        "active_claim": _deserialize_claim(unreleased),
                    },
                )

        now = utc_now_iso()
        conn.execute(
            "UPDATE worktree_claims SET status = 'released', released_at = ?, release_reason = ? "
            "WHERE claim_id = ?",
            (now, reason.strip(), unreleased["claim_id"]),
        )
        # If worktree itself was marked stale solely due to the stale claim and path still exists safely,
        # keep worktree status explicit (active if real non-symlink dir exists and no stale claim remains).
        if wt_row["status"] == "stale" and _is_real_dir_nofollow(wt_row["worktree_path"]):
            conn.execute(
                "UPDATE worktrees SET status = 'active', updated_at = ? WHERE worktree_id = ?",
                (now, wt_id),
            )
        updated = conn.execute(
            "SELECT * FROM worktree_claims WHERE claim_id = ?", (unreleased["claim_id"],)
        ).fetchone()
        assert updated is not None
        return dict(_deserialize_claim(updated), replayed=False)


def mark_worktree_stale(store: MaoStore, worktree_id: str, *, reason: str) -> dict[str, Any]:
    """Explicitly mark a worktree (and any active claim) stale so no writer can silently steal it."""
    _coordinator_only()
    wt_id = identifier(worktree_id, "worktree_id")
    require(isinstance(reason, str) and reason.strip(), "reason must be non-empty")
    _reject_secret_text(reason, "reason")

    now = dispatch_timestamp()
    with store._connect(write=True) as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        if wt_row["status"] in ("removed", "removing", "creating"):
            raise ConflictError(
                f"Cannot mark worktree {wt_id!r} stale in status {wt_row['status']!r}",
                details={"reason": f"worktree_{wt_row['status']}", "worktree_id": wt_id},
            )
        conn.execute(
            "UPDATE worktrees SET status = 'stale', updated_at = ? WHERE worktree_id = ?",
            (now, wt_id),
        )
        conn.execute(
            "UPDATE worktree_claims SET status = 'stale', release_reason = ? "
            "WHERE worktree_id = ? AND status = 'active'",
            (reason.strip(), wt_id),
        )
        updated = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        assert updated is not None
        return _hydrate_worktree_conn(conn, updated)


def retain_worktree(
    store: MaoStore,
    worktree_id: str,
    *,
    reason: str = "",
    clear: bool = False,
) -> dict[str, Any]:
    """Mark a worktree as retained (protected from removal) or clear retention."""
    _coordinator_only()
    wt_id = identifier(worktree_id, "worktree_id")
    if not isinstance(reason, str):
        raise ValidationError("reason must be a string")
    _reject_secret_text(reason, "reason")
    if not clear:
        require(bool(reason.strip()), "--reason is required when marking a worktree retained")

    now = dispatch_timestamp()
    with store._connect(write=True) as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        if wt_row["status"] in ("removed", "removing", "creating"):
            raise ConflictError(
                f"Cannot modify retention for worktree {wt_id!r} in status {wt_row['status']!r}",
                details={"reason": f"worktree_{wt_row['status']}", "worktree_id": wt_id},
            )
        conn.execute(
            "UPDATE worktrees SET retained = ?, retain_reason = ?, updated_at = ? WHERE worktree_id = ?",
            (0 if clear else 1, "" if clear else reason.strip(), now, wt_id),
        )
        updated = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        assert updated is not None
        return _hydrate_worktree_conn(conn, updated)


def remove_worktree(
    store: MaoStore,
    worktree_id: str,
    *,
    confirm: bool = False,
) -> dict[str, Any]:
    """Safely remove a clean, unclaimed, non-retained local worktree; retains git branch by default."""
    _coordinator_only()
    wt_id = identifier(worktree_id, "worktree_id")
    if not confirm:
        raise ValidationError(
            f"Removing worktree {wt_id!r} requires explicit --confirm",
            details={"reason": "confirmation_required", "worktree_id": wt_id},
        )

    # W2/W5: The operation lock is held across the 'removing' intent, Git removal, and finalization.
    with _WorktreeOperationLock(store, wt_id, operation="remove"):
        return _remove_worktree_locked(store, wt_id)


def _remove_worktree_locked(store: MaoStore, wt_id: str) -> dict[str, Any]:
    """Body of remove_worktree; the caller holds the per-worktree operation lock."""
    # W2: Atomically commit 'removing' intent state inside BEGIN IMMEDIATE BEFORE touching Git
    # so concurrent claims, worker launches, and retain calls are blocked across the entire removal.
    with store._connect(write=True) as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        if wt_row["status"] == "removed":
            raise ConflictError(
                f"Worktree {wt_id!r} is already removed",
                details={"reason": "already_removed", "worktree_id": wt_id},
            )
        if wt_row["status"] in ("creating", "removing"):
            raise ConflictError(
                f"Worktree {wt_id!r} has an in-progress operation (status={wt_row['status']!r}); "
                "reconcile or wait before removing",
                details={"reason": f"worktree_{wt_row['status']}", "worktree_id": wt_id},
            )
        if int(wt_row["retained"]) == 1:
            raise ConflictError(
                f"Worktree {wt_id!r} is marked retained ({wt_row['retain_reason']!r}); "
                "clear retention via 'mao worktree retain --clear' before removing",
                details={
                    "reason": "worktree_retained",
                    "worktree_id": wt_id,
                    "retain_reason": wt_row["retain_reason"],
                },
            )
        claim_row = conn.execute(
            "SELECT * FROM worktree_claims WHERE worktree_id = ? AND status IN ('active', 'stale') LIMIT 1",
            (wt_id,),
        ).fetchone()
        if claim_row is not None:
            raise ConflictError(
                f"Cannot remove worktree {wt_id!r} while writer claim {claim_row['claim_id']} "
                f"is {claim_row['status']!r}; release the claim first",
                details={
                    "reason": "active_writer_claim",
                    "worktree_id": wt_id,
                    "claim": _deserialize_claim(claim_row),
                },
            )
        prev_status = str(wt_row["status"])
        wt_snapshot = dict(wt_row)
        wt_path = Path(wt_row["worktree_path"])
        repo_top = Path(wt_row["repo_root"])
        branch_name = str(wt_row["branch"])

        store._assert_no_workspace_overlap_conn(conn, "local", str(wt_path))
        cur = conn.execute(
            "UPDATE worktrees SET status = 'removing', updated_at = ? "
            "WHERE worktree_id = ? AND status = ? AND retained = 0",
            (utc_now_iso(), wt_id, prev_status),
        )
        if cur.rowcount != 1:
            raise ConflictError(
                f"Worktree {wt_id!r} changed concurrently before removal could begin",
                details={"reason": "concurrent_modification", "worktree_id": wt_id},
            )

    def _revert_removing_status(target_status: str) -> None:
        try:
            with store._connect(write=True) as conn:
                conn.execute(
                    "UPDATE worktrees SET status = ?, updated_at = ? "
                    "WHERE worktree_id = ? AND status = 'removing'",
                    (target_status, utc_now_iso(), wt_id),
                )
        except Exception:
            pass

    # W3 + W4: Revalidate checkout identity (no-follow, common dir, git registration) and check modified/untracked/ignored files.
    try:
        identity = verify_worktree_identity(wt_snapshot, require_branch_match=False)
        dirty_lines, ignored_count = _inspect_worktree_dirty(wt_path, worktree_id=wt_id)
        if dirty_lines:
            hidden_count = sum(1 for line in dirty_lines if line.startswith(_HIDDEN_INDEX_PREFIX))
            raise ConflictError(
                f"Refused to remove dirty worktree {wt_id!r}: {len(dirty_lines)} modified, untracked, "
                "ignored, or index-hidden path(s) present",
                details={
                    "reason": "dirty_worktree",
                    "worktree_id": wt_id,
                    "dirty_count": len(dirty_lines),
                    "ignored_count": ignored_count,
                    "hidden_index_count": hidden_count,
                    "dirty_entries": dirty_lines[:20],
                },
            )
    except BaseException:
        _revert_removing_status(prev_status)
        raise

    # Execute git worktree remove WITHOUT --force; inspect actual Git state on any error/timeout (W5).
    try:
        rm_res = _run_git(["worktree", "remove", "--", str(wt_path)], cwd=repo_top)
    except BaseException as exc:
        try:
            git_wts_after = _list_git_worktrees(repo_top)
            in_git = any(w.get("path") == str(wt_path) for w in git_wts_after)
        except Exception:
            in_git = False
        on_disk = os.path.lexists(str(wt_path))
        if in_git and on_disk:
            _revert_removing_status(prev_status)
        else:
            _revert_removing_status("reconcile_needed")
        raise MaoError(
            f"git worktree remove interrupted for {wt_id!r}: {exc}",
            details={
                "reason": "git_remove_partial" if not (in_git and on_disk) else "git_remove_failed",
                "worktree_id": wt_id,
                "in_git": in_git,
                "on_disk": on_disk,
                "reconcile_required": not (in_git and on_disk),
            },
        ) from exc

    if rm_res.returncode != 0:
        try:
            git_wts_after = _list_git_worktrees(repo_top)
            in_git = any(w.get("path") == str(wt_path) for w in git_wts_after)
        except Exception:
            in_git = False
        on_disk = os.path.lexists(str(wt_path))
        if in_git and on_disk:
            _revert_removing_status(prev_status)
            raise MaoError(
                f"git worktree remove failed (registry unchanged): {rm_res.stderr.strip() or rm_res.stdout.strip()}",
                details={
                    "reason": "git_remove_failed",
                    "worktree_id": wt_id,
                    "returncode": rm_res.returncode,
                },
            )
        _revert_removing_status("reconcile_needed")
        raise MaoError(
            f"git worktree remove failed with partial state (marked reconcile_needed): "
            f"{rm_res.stderr.strip() or rm_res.stdout.strip()}",
            details={
                "reason": "git_remove_partial",
                "worktree_id": wt_id,
                "returncode": rm_res.returncode,
                "in_git": in_git,
                "on_disk": on_disk,
                "reconcile_required": True,
            },
        )

    try:
        removed_deliveries = store.cleanup_workspace_deliveries(str(wt_path), wt_snapshot["git_common_dir"])
    except MaoError:
        _revert_removing_status("reconcile_needed")
        raise

    # W3: Check actual Git refs AFTER removal instead of blindly claiming branch_retained=True.
    ref_check = _run_git(["show-ref", "--verify", "--quiet", f"refs/heads/{branch_name}"], cwd=repo_top)
    branch_retained = ref_check.returncode == 0
    actual_branch = identity.get("actual_branch")
    actual_branch_retained: bool | None = None
    if isinstance(actual_branch, str) and actual_branch != branch_name:
        act_check = _run_git(
            ["show-ref", "--verify", "--quiet", f"refs/heads/{actual_branch}"], cwd=repo_top
        )
        actual_branch_retained = act_check.returncode == 0

    # Update registry ONLY AFTER git worktree remove succeeds.
    # If this SQLite write fails, the row remains safely in 'removing' (never 'active') for reconcile_worktree.
    now = utc_now_iso()
    with store._connect(write=True) as conn:
        fin = conn.execute(
            "UPDATE worktrees SET status = 'removed', removed_at = ?, updated_at = ? "
            "WHERE worktree_id = ? AND status = 'removing'",
            (now, now, wt_id),
        )
        updated = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if fin.rowcount != 1 or updated is None:
            # W2: never report a removal we did not finalize ourselves.
            observed = str(updated["status"]) if updated is not None else None
            raise MaoError(
                f"Worktree {wt_id!r} registry row changed during removal (status={observed!r}); "
                "run 'mao worktree reconcile'",
                details={
                    "reason": "worktree_finalize_conflict",
                    "worktree_id": wt_id,
                    "observed_status": observed,
                    "reconcile_required": True,
                },
            )
        out = _hydrate_worktree_conn(conn, updated)
        if removed_deliveries:
            out["removed_delivery_refs"] = removed_deliveries
        out["branch_retained"] = branch_retained
        out["branch"] = branch_name
        if actual_branch is not None and actual_branch != branch_name:
            out["checked_out_branch"] = actual_branch
            out["checked_out_branch_retained"] = actual_branch_retained
        return out


def _reconcile_cas(
    conn: sqlite3.Connection,
    wt_id: str,
    snapshot: dict[str, Any],
    set_sql: str,
    params: tuple[Any, ...],
) -> None:
    """W2/W5: Compare-and-set a reconcile transition against the snapshot inspected under the lock."""
    cur = conn.execute(
        f"UPDATE worktrees SET {set_sql} WHERE worktree_id = ? AND status = ? AND updated_at = ?",
        (*params, wt_id, snapshot["status"], snapshot["updated_at"]),
    )
    if cur.rowcount != 1:
        raise ConflictError(
            f"Worktree {wt_id!r} changed while reconciling; re-run reconcile",
            details={"reason": "concurrent_modification", "worktree_id": wt_id},
        )


def reconcile_worktree(store: MaoStore, worktree_id: str) -> dict[str, Any]:
    """W5: Inspect actual Git and filesystem state to recover partial create/remove operations safely.

    W2/W5: Reconcile takes the same per-worktree operation lock as create/remove, so it refuses
    (`worktree_operation_in_progress`) while a live operation owns the tree and only recovers
    operations whose owning process is gone (the kernel drops the lock on crash).
    """
    _coordinator_only()
    wt_id = identifier(worktree_id, "worktree_id")
    with store._connect() as conn:
        if conn.execute("SELECT 1 FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone() is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
    with _WorktreeOperationLock(store, wt_id, operation="reconcile"):
        return _reconcile_worktree_locked(store, wt_id)


def _reconcile_worktree_locked(store: MaoStore, wt_id: str) -> dict[str, Any]:
    with store._connect() as conn:
        wt_row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        if wt_row is None:
            raise NotFoundError(f"Worktree not found: {wt_id!r}")
        wt_snapshot = dict(wt_row)

    status = str(wt_snapshot["status"])
    wt_path = Path(str(wt_snapshot["worktree_path"]))
    repo_top = Path(str(wt_snapshot["repo_root"]))
    git_wts = _list_git_worktrees(repo_top)
    in_git = any(w.get("path") == str(wt_path) for w in git_wts)
    on_disk = os.path.lexists(str(wt_path))
    now = dispatch_timestamp()

    if not in_git and not on_disk:
        removed_deliveries = store.cleanup_workspace_deliveries(str(wt_path), wt_snapshot["git_common_dir"])
        if status in ("creating", "removing", "reconcile_needed", "active", "stale"):
            with store._connect(write=True) as conn:
                _reconcile_cas(
                    conn,
                    wt_id,
                    wt_snapshot,
                    "status = 'removed', removed_at = COALESCE(removed_at, ?), updated_at = ?",
                    (now, now),
                )
                row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
                assert row is not None
                out = _hydrate_worktree_conn(conn, row)
            if removed_deliveries:
                out["removed_delivery_refs"] = removed_deliveries
            out["reconcile_action"] = "finalized_removed"
            out["git_registered"] = False
            return out

    if in_git and on_disk:
        identity_ok = False
        identity_error: str | None = None
        try:
            verify_worktree_identity(wt_snapshot, require_branch_match=False)
            identity_ok = True
        except MaoError as exc:
            identity_error = exc.message

        if identity_ok and status in ("creating", "removing", "reconcile_needed"):
            with store._connect(write=True) as conn:
                has_stale_claim = (
                    conn.execute(
                        "SELECT 1 FROM worktree_claims WHERE worktree_id = ? AND status = 'stale' LIMIT 1",
                        (wt_id,),
                    ).fetchone()
                    is not None
                )
                target = "stale" if has_stale_claim else "active"
                _reconcile_cas(conn, wt_id, wt_snapshot, "status = ?, updated_at = ?", (target, now))
                row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
                assert row is not None
                out = _hydrate_worktree_conn(conn, row)
            out["reconcile_action"] = f"restored_{target}"
            out["git_registered"] = True
            return out

        if not identity_ok:
            with store._connect(write=True) as conn:
                _reconcile_cas(
                    conn, wt_id, wt_snapshot, "status = 'reconcile_needed', updated_at = ?", (now,)
                )
                row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
                assert row is not None
                out = _hydrate_worktree_conn(conn, row)
            out["reconcile_action"] = "identity_mismatch"
            out["reconcile_error"] = identity_error
            out["git_registered"] = in_git
            return out

    if status == "removed" and not in_git and not on_disk:
        with store._connect() as conn:
            row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
            assert row is not None
            out = _hydrate_worktree_conn(conn, row)
        out["reconcile_action"] = "already_consistent"
        out["git_registered"] = False
        return out

    if status in ("active", "stale") and in_git and on_disk:
        with store._connect() as conn:
            row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
            assert row is not None
            out = _hydrate_worktree_conn(conn, row)
        out["reconcile_action"] = "already_consistent"
        out["git_registered"] = True
        return out

    # Divergent partial state (e.g. missing dir while still in Git, or stray dir not in Git):
    # never delete user files or force-prune; mark reconcile_needed explicitly.
    with store._connect(write=True) as conn:
        _reconcile_cas(conn, wt_id, wt_snapshot, "status = 'reconcile_needed', updated_at = ?", (now,))
        row = conn.execute("SELECT * FROM worktrees WHERE worktree_id = ?", (wt_id,)).fetchone()
        assert row is not None
        out = _hydrate_worktree_conn(conn, row)
    out["reconcile_action"] = "manual_inspection_required"
    out["git_registered"] = in_git
    return out
