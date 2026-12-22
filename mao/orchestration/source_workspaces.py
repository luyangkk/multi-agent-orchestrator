"""Explicit source grants, immutable Git inputs, and independently checked deliveries."""

from __future__ import annotations

from pathlib import Path, PurePosixPath
import re

from mao.errors import BlockedError, NotFoundError, SafetyError
from mao import outcome_git
from mao.orchestration.planning import ancestors
from mao.orchestration.schema import clone, digest, fields, require
from mao.worktrees import create_worktree, get_worktree, verify_worktree_identity


def validate_source(config: dict, contract: dict) -> dict:
    fields(config, ("kind", "repo_path", "base_commit", "allow_temporary_refs"))
    require(config["kind"] == "git_worktree" and config["allow_temporary_refs"] is True,
            "Source workflows require an explicit Git worktree and temporary-ref grant")
    require(isinstance(config["repo_path"], str) and Path(config["repo_path"]).is_absolute(),
            "Source repository path must be absolute")
    root = Path(config["repo_path"])
    require(root.resolve() == root, "Source repository path must not contain symlinks or parent traversal")
    require(isinstance(config["base_commit"], str)
            and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", config["base_commit"]) is not None,
            "Source workflows require an explicit immutable base commit")
    require(contract["scope"]["write_paths"] and "files" in contract["scope"]["tools"],
            "Source workflows require explicitly granted file-write paths")
    require(any(root.is_relative_to(Path(path)) for path in contract["scope"]["read_paths"]),
            "Source repository must be covered by the original read scope")
    for path in contract["scope"]["write_paths"]:
        allowed = Path(path)
        require(allowed.is_absolute() and allowed.resolve() == allowed and allowed.is_relative_to(root),
                "Source write paths must be literal canonical paths inside the approved repository")
        relative = allowed.relative_to(root)
        require(not relative.parts or relative.parts[0].lower() != ".git",
                "Git administration is not an agent write scope")
    return clone(config)


class SourceWorkspaces:
    def __init__(self, store, contract: dict, config: dict, journal):
        self.store, self.contract, self.config, self.journal = store, contract, config, journal
        self.root = Path(config["repo_path"])
        self.git = outcome_git.Git(str(self.root))
        self.allowed = [Path(path).relative_to(self.root).as_posix() for path in contract["scope"]["write_paths"]]

    def prepare(self):
        require(not self.journal.directory.resolve().is_relative_to(self.root),
                "Source workflow sessions and checkouts must be outside the original repository")
        self.git.guard_config()
        baseline = outcome_git.baseline(str(self.root), "source-input", digest(self.journal.data["identity"]),
                                        None, None, set())
        require(baseline["head"] == self.config["base_commit"],
                "Original source HEAD does not match the approved base commit")
        identity = baseline["identity"]
        source = self.journal.data.get("source")
        if source is None:
            source = {"identity": identity, "anchor": "refs/heads/codex/mao-" +
                      digest(self.journal.data["identity"])[:24] + "-input", "anchor_ready": False, "checkouts": {}}
            require(not outcome_git.resolve_delivery(self.git, source["anchor"]), "Source anchor already exists")
            self.journal.data["source"] = source
            self.journal.save()
        require(source["identity"] == identity, "Original source repository identity changed")
        existing = outcome_git.resolve_delivery(self.git, source["anchor"])
        if not existing:
            require(not source["anchor_ready"], "Initialized source anchor disappeared; do not recreate it")
            self.git.run("update-ref", "--no-deref", source["anchor"], self.config["base_commit"],
                         "0" * len(self.config["base_commit"]))
        require(outcome_git.resolve_delivery(self.git, source["anchor"]) == self.config["base_commit"],
                "Source anchor changed")
        source["anchor_ready"] = True
        self.journal.save()

    def check_original(self):
        source = self.journal.data["source"]
        if outcome_git.git_identity(self.git) != source["identity"]:
            raise SafetyError("Original source repository identity changed")
        baseline = outcome_git.baseline(str(self.root), "source-input", digest(self.journal.data["identity"]),
                                        None, None, set())
        if baseline["head"] != self.config["base_commit"]:
            raise SafetyError("Original source HEAD changed; never reset it automatically")
        require(outcome_git.resolve_delivery(self.git, source["anchor"]) == self.config["base_commit"],
                "Source anchor changed")

    def _merged_input(self, observed: dict, names: set[str]) -> str:
        self.check_original()
        ordering = ancestors(observed["plan"]["nodes"])
        chosen = sorted(names, key=lambda name: (len(ordering[name]), name))
        dispatches = []
        for name in chosen:
            require(observed["snapshot"]["nodes"][name]["status"] == "accepted",
                    "Source inputs require independently accepted ancestors")
            dispatch_id = observed["details"][name]["dispatch_id"]
            self.store.verify_settled_outcome(dispatch_id)
            dispatches.append(dispatch_id)
        if not dispatches:
            return self.config["base_commit"]
        anchor = self.journal.data["source"]["anchor"]
        preview = self.store.merge_check_outcomes(dispatches, target=anchor)
        if not preview["clean"]:
            raise BlockedError("Accepted source deliveries conflict; no overwrite or unreviewed merge",
                               details={"steps": preview["steps"]})
        checked = self.store.merge_check_outcomes(dispatches, target=anchor, integrate=True)
        parents = list(dict.fromkeys([self.config["base_commit"]] +
                                    [item["snapshot"] for item in checked["deliveries"]]))
        return outcome_git._commit(self.git, checked["steps"][-1]["tree"], parents, "mao workflow input")

    def _checkout(self, name: str, commit: str) -> dict:
        entries = self.journal.data["source"]["checkouts"]
        entry = entries.get(name)
        if entry is None:
            identity = digest({"session": self.journal.data["identity"], "checkout": name})[:24]
            parent = self.journal.directory / "checkouts"
            parent.mkdir(exist_ok=True)
            require(not parent.is_symlink(), "Checkout directory cannot be a symlink")
            entry = {"commit": commit, "root": str(parent / name), "worktree_id": "auto-wt-" + identity,
                     "branch": "codex/mao-" + identity}
            entries[name] = entry
            self.journal.save()
        require(entry["commit"] == commit, "Source input changed after checkout preparation")
        try:
            record = get_worktree(self.store, entry["worktree_id"])
        except NotFoundError:
            record = create_worktree(self.store, repo_path=str(self.root), dest_path=entry["root"],
                                     branch=entry["branch"], base_ref=commit, worktree_id=entry["worktree_id"])
        require(record["status"] == "active", "Source checkout requires worktree reconciliation")
        verify_worktree_identity(record)
        require(outcome_git.Git(entry["root"]).text("rev-parse", "HEAD^{commit}") == commit,
                "Source checkout HEAD changed")
        return entry

    def prepare_node(self, observed: dict, name: str) -> dict:
        required = ancestors(observed["plan"]["nodes"])[name]
        entry = self._checkout("node-" + name, self._merged_input(observed, required))
        return {**entry, "source_repo": str(self.root), "write_paths": list(self.allowed)}

    def check_node(self, name: str, evidence: dict):
        entry = self.journal.data["source"]["checkouts"]["node-" + name]
        verify_worktree_identity(get_worktree(self.store, entry["worktree_id"]))
        if outcome_git.Git(entry["root"]).text("rev-parse", "HEAD^{commit}") != entry["commit"]:
            raise SafetyError("Worker moved its frozen source HEAD")
        observations = [item for item in evidence["observations"] if item["collector"] == "git_diff"]
        require(observations and not observations[-1]["error"], "Source output needs a successful Git observation")
        for change in observations[-1]["payload"]["incremental"]["changes"]:
            path = change["path"]
            parts = PurePosixPath(path)
            allowed = (not parts.is_absolute() and ".." not in parts.parts and parts.parts
                       and parts.parts[0].lower() != ".git" and any(
                           prefix == "." or path == prefix or path.startswith(prefix + "/")
                           for prefix in self.allowed))
            if not allowed or (change.get("after") and change["after"]["type"] != "file"):
                raise SafetyError("Source change exceeds the approved write scope", details={"path": path})

    def delivery(self, observed: dict) -> dict:
        commit = self._merged_input(observed, {node["id"] for node in observed["plan"]["nodes"]})
        entry = self._checkout("delivery", commit)
        if outcome_git.Git(entry["root"]).run("status", "--porcelain", "--untracked-files=all").stdout:
            raise SafetyError("Verified delivery checkout changed")
        return {**entry, "base_commit": self.config["base_commit"], "original_repo": str(self.root),
                "original_updated": False}

    def check_delivery(self, observed: dict, expected: dict):
        require(self.delivery(observed) == expected, "Final source delivery changed during independent verification")
