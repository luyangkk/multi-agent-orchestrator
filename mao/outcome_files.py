"""Bounded local workspace inventory for outcome providers."""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
import hashlib
import os
from pathlib import Path
import stat
from typing import Any, Iterator

from mao import outcome
from mao.errors import MaoError, ValidationError


class CollectionError(MaoError):
    """The provider could not produce a complete observation."""


LIMITS = {"max_entries": 10000, "max_files": 10000, "max_bytes": 64 * 1024 * 1024}
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW


def limits(params: dict[str, Any]) -> dict[str, int]:
    result = {}
    for key, maximum in LIMITS.items():
        value = params.get(key, maximum)
        if type(value) is not int or not 0 <= value <= maximum:
            raise ValidationError(f"{key} must be an integer between 0 and {maximum}")
        result[key] = value
    return result


def relative_paths(root: str, paths: set[str]) -> set[str]:
    root = os.path.realpath(root)
    relative = set()
    for path in paths:
        parent, filename = os.path.split(os.path.abspath(path))
        # Protocol files must be opened without following a symlink at the leaf.
        rel = os.path.relpath(os.path.join(os.path.realpath(parent), filename), root)
        if rel != "." and rel != ".." and not rel.startswith("../"):
            relative.add(rel)
    return relative


def _stamp(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _assert_same(before: os.stat_result, after: os.stat_result, rel: str) -> None:
    if _stamp(before) != _stamp(after):
        raise CollectionError(f"Workspace entry changed during collection: {rel!r}")


@contextmanager
def _root_fd(root: str, identity: dict[str, int]) -> Iterator[int]:
    fd = os.open(root, _DIR_FLAGS)
    try:
        info = os.fstat(fd)
        if (info.st_dev, info.st_ino) != (identity["device"], identity["inode"]):
            raise CollectionError("Workspace root identity changed")
        yield fd
        _assert_same(info, os.lstat(root), ".")
    finally:
        os.close(fd)


def _read_file(
    parent: int, name: str, info: os.stat_result, budget: int, *, keep_bytes: bool = False,
) -> tuple[str, bytes]:
    if not info.st_mode & 0o444:
        raise CollectionError(f"Unreadable workspace file: {name!r}")
    if info.st_size > budget:
        raise CollectionError("Workspace collection exceeds max_bytes")
    sha = hashlib.sha256()
    data = bytearray()
    with os.fdopen(os.open(name, _FILE_FLAGS, dir_fd=parent), "rb") as source:
        _assert_same(info, os.fstat(source.fileno()), name)
        consumed = 0
        while True:
            block = source.read(min(65536, budget - consumed + 1))
            if not block:
                break
            consumed += len(block)
            if consumed > budget:
                raise CollectionError("Workspace collection exceeds max_bytes")
            sha.update(block)
            if keep_bytes:
                data.extend(block)
        _assert_same(info, os.fstat(source.fileno()), name)
    _assert_same(info, os.stat(name, dir_fd=parent, follow_symlinks=False), name)
    return sha.hexdigest(), bytes(data)


def _text(value: str) -> str:
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise CollectionError(f"Workspace path or symlink target is not UTF-8: {value!r}") from exc
    return value


def _validate_links(root: str, links: dict[str, str], excluded: set[str]) -> None:
    root_prefix = root.rstrip("/") + "/"

    def components(target: str) -> list[str]:
        if target.startswith("/"):
            if target == root:
                return []
            if not target.startswith(root_prefix):
                raise CollectionError(f"Symlink target escapes workspace: {target!r}")
            target = target[len(root_prefix):]
        return target.split("/")

    for rel, target in links.items():
        prefix = [] if target.startswith("/") else rel.split("/")[:-1]
        remaining = deque(components(target))
        expansions = 0
        while remaining:
            part = remaining.popleft()
            if not part or part == ".":
                continue
            if part == "..":
                if not prefix:
                    raise CollectionError(f"Symlink escapes workspace: {rel!r}")
                prefix.pop()
                continue
            entry = "/".join([*prefix, part])
            if entry in excluded:
                raise CollectionError(f"Symlink crosses an excluded workspace path: {rel!r}")
            link = links.get(entry)
            if link is None:
                prefix.append(part)
                continue
            expansions += 1
            if expansions > 40:
                raise CollectionError(f"Symlink chain cannot be resolved within workspace: {rel!r}")
            if link.startswith("/"):
                prefix = []
            remaining.extendleft(reversed(components(link)))


def inventory(
    root: str, identity: dict[str, int], excluded: set[str], budget: dict[str, int],
) -> dict[str, Any]:
    entries: dict[str, dict[str, Any]] = {}
    links: dict[str, str] = {}
    count = 0
    size = 0

    def visit(directory: int, prefix: str) -> None:
        nonlocal count, size
        with os.scandir(directory) as scanned:
            for entry in scanned:
                rel = f"{prefix}/{entry.name}" if prefix else entry.name
                if rel in excluded:
                    continue
                _text(rel)
                count += 1
                if count > budget["max_entries"]:
                    raise CollectionError("Workspace collection exceeds max_entries")
                info = entry.stat(follow_symlinks=False)
                mode = info.st_mode
                if stat.S_ISDIR(mode):
                    if not mode & 0o444 or not mode & 0o111:
                        raise CollectionError(f"Unreadable workspace directory: {rel!r}")
                    child = os.open(entry.name, _DIR_FLAGS, dir_fd=directory)
                    try:
                        _assert_same(info, os.fstat(child), rel)
                        visit(child, rel)
                        _assert_same(info, os.stat(entry.name, dir_fd=directory, follow_symlinks=False), rel)
                    finally:
                        os.close(child)
                    continue
                if len(entries) >= budget["max_files"]:
                    raise CollectionError("Workspace collection exceeds max_files")
                if stat.S_ISREG(mode):
                    kind = "file"
                    sha, _ = _read_file(directory, entry.name, info, budget["max_bytes"] - size)
                    length = info.st_size
                elif stat.S_ISLNK(mode):
                    kind = "symlink"
                    links[rel] = _text(os.readlink(entry.name, dir_fd=directory))
                    link_bytes = os.fsencode(links[rel])
                    length = len(link_bytes)
                    sha = hashlib.sha256(link_bytes).hexdigest()
                    _assert_same(info, os.stat(entry.name, dir_fd=directory, follow_symlinks=False), rel)
                else:
                    raise CollectionError(f"Unsupported special workspace entry: {rel!r}")
                size += length
                if size > budget["max_bytes"]:
                    raise CollectionError("Workspace collection exceeds max_bytes")
                entries[rel] = {"type": kind, "mode": f"{stat.S_IMODE(mode):04o}", "sha256": sha, "size": length}
                if rel in links:
                    entries[rel]["target"] = links[rel]

    try:
        with _root_fd(root, identity) as fd:
            mode = os.fstat(fd).st_mode
            if not mode & 0o444 or not mode & 0o111:
                raise CollectionError(f"Unreadable workspace directory: {root!r}")
            visit(fd, "")
            _validate_links(root, links, excluded)
    except (OSError, RecursionError) as exc:
        raise CollectionError(f"Cannot scan workspace: {exc}") from exc
    return {"entries": entries, "entry_count": count, "bytes": size}


def file_changes(before: dict[str, Any], after: dict[str, Any], excluded: set[str]) -> list[dict[str, Any]]:
    changes = []
    for path in sorted((before.keys() | after.keys()) - excluded):
        old, new = before.get(path), after.get(path)
        if old != new:
            changes.append({
                "path": path, "status": "A" if old is None else "D" if new is None else "M",
                "before": old, "after": new,
            })
    return changes


def read_structured(
    root: str, identity: dict[str, int], rel: str, excluded: set[str], budget: dict[str, int],
) -> dict[str, Any]:
    path = Path(rel)
    if path.is_absolute() or not path.parts or ".." in path.parts or "\\" in rel or "\0" in rel:
        raise CollectionError("Structured collector requires a workspace-relative JSON file")
    if any(str(parent) in excluded for parent in (path, *path.parents)):
        raise CollectionError("Structured collector cannot read a protocol file")
    try:
        with _root_fd(root, identity) as fd:
            directory = os.dup(fd)
            try:
                for part in path.parts[:-1]:
                    child = os.open(part, _DIR_FLAGS, dir_fd=directory)
                    os.close(directory)
                    directory = child
                info = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode):
                    raise CollectionError(f"Structured output is not a regular file: {rel!r}")
                sha, raw = _read_file(directory, path.name, info, budget["max_bytes"], keep_bytes=True)
            finally:
                os.close(directory)
        value = outcome.parse_json(raw.decode("utf-8"))
    except (OSError, UnicodeError, ValidationError) as exc:
        raise CollectionError(f"Cannot read structured output {rel!r}: {exc}") from exc
    return {"path": str(path), "sha256": sha, "mode": f"{stat.S_IMODE(info.st_mode):04o}", "value": value}
