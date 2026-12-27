"""Git snapshots and cumulative merge previews for outcome workspaces."""

from __future__ import annotations

import base64
import os
from pathlib import Path
import re
import stat
import subprocess
from tempfile import TemporaryDirectory
from typing import Any

from mao.errors import ConflictError, ValidationError
from mao.models import open_regular_nofollow
from mao.outcome import local_workspace_identity
from mao.outcome_files import CollectionError


class Git:
    def __init__(self, path: str, *, common: bool = False):
        self.path = path
        self.common = common

    def run(
        self, *args: str, allowed: tuple[int, ...] = (0,), data: bytes | None = None,
        index: str | None = None,
    ) -> subprocess.CompletedProcess:
        env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_ALLOW_PROTOCOL": "",
            "GIT_NO_LAZY_FETCH": "1",
            "LC_ALL": "C",
            "GIT_AUTHOR_NAME": "mao",
            "GIT_AUTHOR_EMAIL": "mao@localhost",
            "GIT_COMMITTER_NAME": "mao",
            "GIT_COMMITTER_EMAIL": "mao@localhost",
            "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
            "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z",
        }
        if index is not None:
            env["GIT_INDEX_FILE"] = index
        command = [
            "git", "--no-optional-locks", "--no-replace-objects", "-c", "core.fsmonitor=false",
            "-c", "core.hooksPath=/dev/null",
            "-c", "core.attributesFile=/dev/null", "-c", "core.quotePath=true",
        ]
        if self.common:
            command.append(f"--git-dir={self.path}")
        try:
            result = subprocess.run(
                [*command, *args], cwd=self.path, env=env, input=data, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, timeout=60, check=False,
                **({"stdin": subprocess.DEVNULL} if data is None else {}),
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise CollectionError(f"Git {args[0]} failed: {exc}") from exc
        if result.returncode not in allowed:
            detail = result.stderr.decode("utf-8", "backslashreplace").strip()
            raise CollectionError(f"Git {args[0]} failed ({result.returncode}): {detail}")
        return result

    def text(self, *args: str, **kwargs: Any) -> str:
        return _decode(self.run(*args, **kwargs).stdout).rstrip("\n")

    def worktree_roots(self) -> list[bytes]:
        entries = self.run("worktree", "list", "--porcelain", "-z").stdout.split(b"\0")
        return [entry.removeprefix(b"worktree ") for entry in entries if entry.startswith(b"worktree ")]

    def guard_config(self) -> None:
        disallowed = self.run(
            "config", "--name-only", "--get-regexp", r"^(filter\..*\.(clean|process)|merge\..*\.driver)$",
            allowed=(0, 1),
        )
        if disallowed.returncode == 0:
            raise CollectionError("Git snapshot and merge providers require Git configured without external filters or merge drivers")


def _decode(value: bytes) -> str:
    try:
        return value.decode("utf-8")
    except UnicodeError as exc:
        raise CollectionError("Git path or metadata is not UTF-8") from exc


def git_identity(git: Git) -> dict[str, Any]:
    parts = git.text(
        "rev-parse", "--path-format=absolute", "--show-toplevel", "--git-common-dir", "--absolute-git-dir"
    ).splitlines()
    if len(parts) != 3:
        raise CollectionError("Could not resolve Git checkout identity")
    root = parts[0]
    if root != git.path:
        raise CollectionError("git_worktree workspace must be the root of a Git checkout")
    common = os.path.realpath(parts[1])
    admin = os.path.realpath(parts[2])
    worktrees = git.worktree_roots()
    if os.fsencode(root) not in worktrees:
        raise CollectionError("Git checkout is not registered as a worktree")
    if admin != common:
        _assert_worktree_backlink(Path(root), Path(common), Path(admin))
    elif worktrees[0] != os.fsencode(root):
        raise CollectionError("Git checkout shares another worktree's index or HEAD")
    return {
        "common_dir": common, "common_identity": local_workspace_identity(common),
        "git_dir": admin, "git_identity": local_workspace_identity(admin),
    }


def _assert_worktree_backlink(root: Path, common: Path, admin: Path) -> None:
    own_link = root / ".git"
    try:
        if admin.parent != common / "worktrees" or not stat.S_ISREG(own_link.lstat().st_mode):
            raise CollectionError("Git checkout does not use a linked worktree admin directory")
        fd = open_regular_nofollow(admin / "gitdir", os.O_RDONLY | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as pointer:
            raw = pointer.read(8193)
        if len(raw) > 8192:
            raise CollectionError("Git worktree admin back-pointer exceeds the path limit")
        backlink = (admin / os.fsdecode(raw.rstrip(b"\n"))).resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise CollectionError(f"Cannot verify Git worktree admin back-pointer: {exc}") from exc
    if backlink != own_link:
        raise CollectionError("Git checkout shares another worktree's index or HEAD")


def _exclude_pathspecs(excluded: set[str]) -> list[str]:
    return [f":(exclude,literal){path}" for path in sorted(excluded)]


def _status(git: Git, excluded: set[str] | None = None) -> list[str]:
    # The non-NUL porcelain format quotes paths, preserving each record on one line.
    return git.text(
        "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none", "--no-renames",
        "--", ".", *_exclude_pathspecs(excluded or set()),
    ).splitlines()


def existing_git_status(root: str, excluded: set[str]) -> dict[str, Any] | None:
    git = Git(root)
    if git.run("rev-parse", "--is-inside-work-tree", allowed=(0, 128)).stdout != b"true\n":
        if os.path.lexists(os.path.join(root, ".git")):
            raise CollectionError("Cannot inspect Git metadata in existing workspace")
        return None
    git.guard_config()
    entries = _status(git, excluded)
    return {
        "head": git.text("rev-parse", "--verify", "HEAD", allowed=(0, 128)) or None,
        "root": git.text("rev-parse", "--show-toplevel"),
        "entries": entries,
        "tracked": sum(not line.startswith("?? ") for line in entries),
        "untracked": sum(line.startswith("?? ") for line in entries),
    }


def _tree_without_gitlinks(git: Git, rev: str) -> None:
    entries = git.run("ls-tree", "-r", "-z", rev).stdout.split(b"\0")
    if any(entry.startswith(b"160000 ") for entry in entries):
        raise CollectionError("Git snapshot contains a gitlink (submodule or nested repository)")


def _checkout(git: Git) -> dict[str, str]:
    return {
        "head": git.text("rev-parse", "--verify", "HEAD^{commit}"),
        "symbolic_head": git.text("symbolic-ref", "-q", "HEAD", allowed=(0, 1)),
    }


def _snapshot_tree(
    git: Git, head: str, excluded: set[str] | None = None, restore: str | None = None,
) -> str:
    index_entries = git.run("ls-files", "--stage", "-z").stdout
    excluded_bytes = {os.fsencode(path) for path in excluded or set()}
    tracked = []
    for entry in index_entries.split(b"\0"):
        if not entry:
            continue
        metadata, path = entry.split(b"\t", 1)
        mode, _, stage = metadata.split()
        if stage != b"0":
            raise CollectionError("Git index has unmerged entries")
        if mode == b"160000":
            raise CollectionError("Git index contains a gitlink (submodule)")
        if path not in excluded_bytes:
            tracked.append(entry + b"\0")
    _tree_without_gitlinks(git, head)
    if excluded_bytes and restore:
        for entry in git.run("ls-tree", "-r", "-z", restore).stdout.split(b"\0"):
            metadata, _, path = entry.partition(b"\t")
            if path in excluded_bytes:
                mode, _, oid = metadata.split()
                tracked.append(mode + b" " + oid + b" 0\t" + path + b"\0")
    with TemporaryDirectory(prefix="mao-delivery-") as scratch:
        index = str(Path(scratch) / "index")
        git.run("read-tree", "--empty", index=index)
        # Seed tracked additions from the real index while dropping its stat cache and flags.
        if tracked:
            git.run("update-index", "-z", "--index-info", data=b"".join(tracked), index=index)
        git.run(
            "-c", "core.filemode=true", "-c", "core.sparseCheckout=false", "add", "-A", "--", ".",
            *_exclude_pathspecs(excluded or set()), index=index,
        )
        tree = git.text("write-tree", index=index)
    _tree_without_gitlinks(git, tree)
    if index_entries != git.run("ls-files", "--stage", "-z").stdout:
        raise CollectionError("Git index changed during snapshot")
    return tree


def _commit(git: Git, tree: str, parents: list[str], message: str) -> str:
    parent_args = [part for parent in parents for part in ("-p", parent)]
    return git.text("commit-tree", tree, *parent_args, "-m", message)


def delivery_ref(dispatch_id: str) -> str:
    return f"refs/mao/deliveries/{dispatch_id}"


def _resolve_ref(git: Git, ref: str) -> str:
    return git.text("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}", allowed=(0, 128))


def resolve_delivery(git: Git, ref: str) -> str:
    if git.run("symbolic-ref", "-q", ref, allowed=(0, 1, 128)).returncode == 0:
        raise CollectionError(f"Git delivery ref must be a direct ref: {ref!r}")
    return _resolve_ref(git, ref)


def _owner(scope: str, dispatch_id: str) -> str:
    return f"mao delivery {scope} {dispatch_id}"


def baseline(
    root: str, dispatch_id: str, scope: str, prior: dict[str, Any] | None,
    prior_dispatch: str | None, excluded: set[str],
) -> dict[str, Any]:
    git = Git(root)
    git.run("check-ref-format", delivery_ref(dispatch_id))
    identity = git_identity(git)
    git.guard_config()
    checkout = _checkout(git)
    head = checkout["head"]
    continuation = prior is not None and (
        (prior["identity"]["common_dir"], prior["identity"]["common_identity"])
        == (identity["common_dir"], identity["common_identity"])
    )
    same_checkout = continuation and prior["identity"] == identity
    base = prior["base"] if continuation else head
    tree = _snapshot_tree(git, head, excluded if same_checkout else None, base)
    if not same_checkout:
        hidden = [
            line for line in git.text("ls-files", "-v").splitlines()
            if line.startswith("S ") or (len(line) > 1 and line[0].islower() and line[1] == " ")
        ]
        head_tree = git.text("rev-parse", "HEAD^{tree}")
        if _status(git) or tree != head_tree:
            detail = " (including possible hidden index changes)" if hidden else ""
            raise CollectionError(f"First Git workspace claim requires a clean checkout{detail}")
    if _checkout(git) != checkout or git_identity(git) != identity:
        raise CollectionError("Git checkout changed during baseline capture")

    start = head
    previous_delivery = resolve_delivery(git, delivery_ref(prior_dispatch)) if continuation and prior_dispatch else ""
    if previous_delivery and git.text("show", "-s", "--format=%B", previous_delivery) == _owner(scope, prior_dispatch):
        start = previous_delivery
    if tree != git.text("rev-parse", f"{start}^{{tree}}"):
        start = _commit(git, tree, [start], f"mao baseline {scope} {dispatch_id}")
    return {"identity": identity, "base": base, "start": start, "start_tree": tree, **checkout}


def _diff(git: Git, before: str, after: str) -> dict[str, Any]:
    raw = git.run("diff", "--raw", "-z", "--no-abbrev", "--no-renames", before, after, "--").stdout
    tokens = raw.split(b"\0")
    changes = []
    for meta, path in zip(tokens[0::2], tokens[1::2]):
        old_mode, new_mode, old_oid, new_oid, status = _decode(meta[1:]).split()
        changes.append({
            "path": _decode(path), "status": status,
            "before": {"mode": old_mode, "oid": old_oid, "type": _git_type(old_mode)} if old_mode != "000000" else None,
            "after": {"mode": new_mode, "oid": new_oid, "type": _git_type(new_mode)} if new_mode != "000000" else None,
        })
    patch = git.run(
        "diff", "--binary", "--full-index", "--no-renames", "--no-ext-diff", "--no-textconv", "--no-color",
        "--src-prefix=a/", "--dst-prefix=b/", before, after, "--",
    ).stdout
    if len(patch) > 64 * 1024 * 1024:
        raise CollectionError("Git diff exceeds maximum observation byte limit")
    try:
        rendered = patch.decode("utf-8")
        encoding = "utf-8"
    except UnicodeError:
        rendered = base64.b64encode(patch).decode("ascii")
        encoding = "base64"
    return {"changes": changes, "patch": rendered, "patch_encoding": encoding}


def _git_type(mode: str) -> str:
    return "symlink" if mode == "120000" else "file"


def collect(
    root: str, saved: dict[str, Any], dispatch_id: str, scope: str, excluded: set[str], *, dry: bool,
) -> dict[str, Any]:
    git = Git(root)
    if git_identity(git) != saved["identity"]:
        raise CollectionError("Git worktree identity changed")
    git.guard_config()
    checkout = _checkout(git)
    tree = _snapshot_tree(git, checkout["head"], excluded, saved["base"])
    if _checkout(git) != checkout or git_identity(git) != saved["identity"]:
        raise CollectionError("Git checkout changed during collection")
    snapshot = _commit(git, tree, [saved["start"]], _owner(scope, dispatch_id))
    incremental = _diff(git, saved["start"], snapshot)
    cumulative = incremental if saved["base"] == saved["start"] else _diff(git, saved["base"], snapshot)
    ref = delivery_ref(dispatch_id)
    current = resolve_delivery(git, ref)
    if dry:
        if current != snapshot:
            raise CollectionError("Git delivery ref drifted")
    else:
        if current and git.text("show", "-s", "--format=%B", current) != _owner(scope, dispatch_id):
            raise CollectionError("Git delivery ref is already owned by another workspace")
        if current != snapshot:
            git.run("update-ref", "--no-deref", ref, snapshot, current or "0" * len(snapshot))
    return {
        "ref": ref, "snapshot": snapshot, "tree": tree, "base": saved["base"], "start": saved["start"],
        **checkout, "incremental": incremental, "cumulative": cumulative,
        "no_change": not cumulative["changes"],
    }


def remove_delivery(git: Git, scope: str, dispatch_id: str) -> str | None:
    ref = delivery_ref(dispatch_id)
    current = resolve_delivery(git, ref)
    if current and git.text("show", "-s", "--format=%B", current) == _owner(scope, dispatch_id):
        git.run("update-ref", "--no-deref", "-d", ref, current)
        return ref
    return None


def target_commit(git: Git, target: str) -> tuple[str, str]:
    ref = git.text("rev-parse", "--symbolic-full-name", "--verify", "--end-of-options", target, allowed=(0, 128))
    if not ref.startswith(("refs/heads/", "refs/remotes/", "refs/tags/")):
        raise ValidationError("Merge target must resolve to a branch, remote-tracking branch, or tag")
    oid = _resolve_ref(git, ref)
    if not oid:
        raise ConflictError("Merge target no longer resolves to a commit")
    return ref, oid


def merge_preview(
    git: Git, target: str, deliveries: list[dict[str, str]], *, expected: dict[str, Any] | None = None,
) -> dict[str, Any]:
    git.guard_config()
    ref, target_oid = target_commit(git, target)
    if expected is not None and (
        expected["target_ref"] != ref or expected["target_oid"] != target_oid or expected["deliveries"] != deliveries
    ):
        raise ConflictError("Merge target or delivery drifted since merge-check")
    received = target_oid
    steps = []
    for delivery in deliveries:
        snapshot = delivery["snapshot"]
        if resolve_delivery(git, delivery["ref"]) != snapshot:
            raise ConflictError(f"Git delivery ref drifted for {delivery['dispatch_id']!r}")
        result = git.run("merge-tree", "--write-tree", "--name-only", "-z", received, snapshot, allowed=(0, 1))
        tree, _, output = result.stdout.partition(b"\0")
        merged_tree = _decode(tree).strip()
        if not re.fullmatch("[0-9a-f]{40}|[0-9a-f]{64}", merged_tree):
            raise CollectionError("Unexpected git merge-tree output")
        paths = []
        if result.returncode:
            paths = [_decode(path) for path in output.split(b"\0\0", 1)[0].split(b"\0") if path]
        steps.append({
            "dispatch_id": delivery["dispatch_id"], "tree": merged_tree,
            "clean": result.returncode == 0, "conflicts": paths,
        })
        if result.returncode:
            break
        received = _commit(git, merged_tree, [received, snapshot] if received != snapshot else [received], "mao merge preview")
    if (ref, target_oid) != target_commit(git, target):
        raise ConflictError("Merge target drifted during merge-check")
    if any(resolve_delivery(git, delivery["ref"]) != delivery["snapshot"] for delivery in deliveries):
        raise ConflictError("Git delivery ref drifted during merge-check")
    if not steps:
        raise ValidationError("Merge check requires at least one Git delivery")
    return {
        "target_ref": ref, "target_oid": target_oid, "deliveries": deliveries, "steps": steps,
        "clean": len(steps) == len(deliveries) and steps[-1]["clean"],
    }
