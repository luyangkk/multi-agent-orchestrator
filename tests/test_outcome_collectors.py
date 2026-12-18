"""Outcome-v2 provider, snapshot, and integration coverage."""

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from mao.cli import main
from mao.db import MaoStore
from mao.errors import BlockedError, ConflictError, ValidationError
from mao.models import utc_now_iso
from mao.worktrees import create_worktree, reconcile_worktree, remove_worktree


class OutcomeCollectorTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for key in ("MAO_DISPATCH_ID", "MAO_LAUNCH_TOKEN", "MAO_TASK_ID"):
            os.environ.pop(key, None)
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.store = MaoStore(self.root / "state")
        self.store.create_run("Collectors", run_id="run")

    def task(self, name, *, kind="task_dir", root=None, access="write", outcome="file_set", params=None):
        folder = self.root / name
        folder.mkdir()
        brief = folder / "TASK.md"
        brief.write_text("Frozen task brief\n")
        self.store.create_task("run", name, str(brief), task_id=name)
        self.store.register_workspace(name, kind, str(root or folder))
        self.store.set_task_spec(name, {
            "family": "fixture",
            "workspace": {"kind": kind, "ref": name, "access": access},
            "required_outcomes": [{"id": "deliverable", "kind": outcome, "params": params or {}}],
            "checks": [{"id": "review", "kind": "human", "required": True}],
        })
        return folder

    def claim(self, task, dispatch=None):
        return self.store.create_dispatch(
            task, protocol="outcome-v2", workspace_id=task, dispatch_id=dispatch or f"{task}-attempt",
        )

    def start(self, dispatch, *, log=None):
        workspace = self.store.get_workspace(dispatch["workspace_id"])
        self.store.register_worker(
            dispatch["dispatch_id"], adapter="codex", workdir=workspace["root"],
            command=["fixture"], log_file=str(log or (self.root / "worker.log")), status="running",
        )

    def exit(self, dispatch, *, files=(), items=None, completion="complete"):
        key = dispatch["dispatch_id"]
        self.store.declare_outcome(
            key, completion, {"items": [{"id": "deliverable"}] if items is None else items},
            launch_token=dispatch["launch_token"],
        )
        self.store.record_receipt(key, "succeeded", "fixture", files_changed=list(files),
                                  launch_token=dispatch["launch_token"])
        self.store.claim_worker_terminal(
            key, "exited", exit_code=0, termination_reason="normal_exit", exit_confirmed_at=utc_now_iso(),
        )

    def review(self, dispatch):
        key = dispatch["dispatch_id"]
        shown = self.store.get_outcome(key)
        self.store.review_outcome(key, "review", shown["subject_digest"], "peer", "pass", notes="checked delivery")
        return self.store.get_outcome(key)["candidate_seal"]

    def finish(self, dispatch, seal=None):
        return self.store.finish_outcome_dispatch(
            dispatch["dispatch_id"], seal=seal or self.review(dispatch), notes="accepted",
        )

    def cli(self, *args, code=0):
        out = StringIO()
        err = StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            actual = main(["--state-dir", str(self.store.state_dir), "--json", *args])
        self.assertEqual(actual, code, out.getvalue() + err.getvalue())
        return json.loads(out.getvalue() or err.getvalue())

    def git(self, cwd, *args, data=None, code=0):
        result = subprocess.run(["git", *args], cwd=cwd, input=data, capture_output=True, check=False)
        self.assertEqual(result.returncode, code, result.stderr.decode(errors="replace"))
        return result.stdout

    def repo(self):
        if not shutil.which("git"):
            self.skipTest("requires Git")
        repo = self.root / "repo"
        self.git(self.root, "init", "-q", "-b", "main", str(repo))
        self.git(repo, "config", "user.email", "fixture@example.test")
        self.git(repo, "config", "user.name", "Fixture")
        (repo / "one").write_text("one\n")
        (repo / "two").write_text("two\n")
        (repo / "old").write_text("rename contents\n")
        self.git(repo, "add", ".")
        self.git(repo, "commit", "-qm", "base")
        return repo

    def linked(self, repo, name):
        path = self.root / f"checkout-{name}"
        create_worktree(
            self.store, repo_path=str(repo), dest_path=str(path), branch=f"branch-{name}",
            worktree_id=f"worktree-{name}",
        )
        self.task(name, kind="git_worktree", root=path, outcome="git_diff")
        return path

    def git_index(self, path):
        location = self.git(path, "rev-parse", "--path-format=absolute", "--git-path", "index")
        return Path(os.fsdecode(location.rstrip())).read_bytes()

    def read_payload(self, dispatch):
        result = self.store.collect_outcome(dispatch["dispatch_id"])
        self.assertEqual(result["state"], "observed", result)
        return result["observations"][0]["payload"]

    def test_file_set_baseline_omissions_exact_exclusions_and_drift(self):
        path = self.task("files")
        (path / "before").write_text("before")
        (path / "deleted").write_text("delete")
        (path / "old").write_text("same bytes")
        (path / "before").chmod(0o644)
        (path / "sub").mkdir()
        dispatch = self.claim("files")
        key = dispatch["dispatch_id"]
        log = path / "custom.log"
        self.start(dispatch, log=log)
        with self.assertRaisesRegex(ConflictError, "confirmed exit"):
            self.store.collect_outcome(key)
        (path / "before").chmod(0o755)
        (path / "deleted").unlink()
        (path / "old").rename(path / "renamed")
        (path / "result.md").write_text("result")
        (path / "sub" / "TASK.md").write_text("ordinary nested file")
        (path / "someone.receipt.json").write_text("ordinary receipt-like file")
        (path / f"{key}.receipt.json").write_text("protocol receipt")
        log.write_text("protocol log")
        (path / f"{key}.log").write_text("deliverable with unused default log filename")
        (path / "link").symlink_to("result.md")
        self.exit(dispatch, files=[str(path / "result.md"), "unwritten"])
        with self.assertRaisesRegex(ValidationError, "directly"):
            self.store.observe_outcome(key, "deliverable", "fixture", "1", {})
        result = self.cli("outcome", "observe", key)
        payload = result["observations"][0]["payload"]
        diff = {change["path"]: change for change in payload["changes"]}
        self.assertEqual(
            {name: change["status"] for name, change in diff.items()},
            {"before": "M", "deleted": "D", "old": "D", "renamed": "A", "result.md": "A",
             "link": "A", "someone.receipt.json": "A", "sub/TASK.md": "A", f"{key}.log": "A"},
        )
        self.assertEqual(diff["before"]["after"]["mode"], "0755")
        self.assertEqual(diff["old"]["before"]["sha256"], diff["renamed"]["after"]["sha256"])
        self.assertEqual(diff["link"]["after"]["type"], "symlink")
        self.assertNotIn("result.md", payload["undeclared_paths"])
        self.assertIn("renamed", payload["undeclared_paths"])
        self.assertEqual(payload["declared_paths_without_change"], ["unwritten"])
        self.assertEqual(result, self.cli("outcome", "observe", key))
        seal = self.review(dispatch)
        (path / "result.md").write_text("drift")
        with self.assertRaisesRegex(ConflictError, "drift"):
            self.finish(dispatch, seal)
        self.assertEqual(self.store.get_workspace("files")["claims"][0]["state"], "active")
        self.read_payload(dispatch)
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")

    def test_symlinked_workspace_parent_excludes_protocol_paths(self):
        actual = self.root / "actual"
        actual.mkdir()
        alias = self.root / "alias"
        alias.symlink_to(actual, target_is_directory=True)
        self.store = MaoStore(alias / "state")
        self.store.create_run("Symlink exclusions", run_id="run")
        self.root = alias
        path = self.task("files", kind="existing_dir", root=alias)
        dispatch = self.claim("files")
        log = path / "worker.log"
        self.start(dispatch, log=log)
        log.write_text("protocol log")
        receipt = path / f"{dispatch['dispatch_id']}.receipt.json"
        receipt.write_text("protocol receipt")
        self.exit(dispatch, completion="no_op")
        with self.store._connect() as conn:
            row = self.store._get_dispatch_row(conn, dispatch["dispatch_id"])
            workspace = self.store._workspace_row(conn, "files")
            excluded = self.store._collector_context_conn(conn, row, workspace)["excluded"]
        self.assertTrue({"state/state.db", "files/TASK.md", f"files/{log.name}", f"files/{receipt.name}"} <= excluded,
                        excluded)
        self.assertTrue(self.read_payload(dispatch)["no_change"])

    def test_worker_start_records_baseline_before_spawn(self):
        path = self.task("spawn")
        (path / "pre-existing").write_text("seed")
        binary = self.root / "fixture-codex"
        binary.write_text(
            f"#!{sys.executable}\n"
            "from pathlib import Path\n"
            "import os, sys\n"
            "root = Path(os.environ['MAO_TASK_DIR'])\n"
            "(root / 'pre-existing').write_text('modified in child')\n"
            "(root / 'additional').write_text('child output')\n"
            "Path(sys.argv[sys.argv.index('-o') + 1]).write_text('final message')\n"
            "print('worker log')\n"
        )
        binary.chmod(0o700)
        started = self.cli(
            "worker", "start", "--task", "spawn", "--agent", "codex", "--binary", str(binary),
            "--protocol", "outcome-v2", "--workspace-id", "spawn", "--wait", "--timeout", "15",
        )
        self.assertEqual(started["worker"]["exit_code"], 0)
        dispatch = started["dispatch"]
        self.exit(dispatch)
        payload = self.read_payload(dispatch)
        self.assertEqual({item["path"]: item["status"] for item in payload["changes"]},
                         {"additional": "A", "pre-existing": "M"})
        self.finish(dispatch)

    def test_file_set_errors_have_no_partial_payload(self):
        cases = {
            "escape": ({}, lambda root: (root / "escape").symlink_to("../outside"), "escapes"),
            "chain": ({}, lambda root: ((root / "first").symlink_to("second"),
                                       (root / "second").symlink_to(self.root / "outside")), "escapes"),
            "bytes": ({"max_bytes": 1}, lambda root: (root / "large").write_bytes(b"abc"), "max_bytes"),
            "entries": ({"max_entries": 1}, lambda root: ((root / "a").mkdir(), (root / "b").mkdir()), "max_entries"),
            "files-limit": ({"max_files": 0}, lambda root: (root / "a").touch(), "max_files"),
            "special": ({}, lambda root: os.mkfifo(root / "fifo"), "special"),
            "unreadable": ({}, lambda root: ((root / "locked").touch(), (root / "locked").chmod(0)), "Unreadable"),
        }
        for name, (params, change, message) in cases.items():
            with self.subTest(name=name):
                root = self.task(name, params=params)
                dispatch = self.claim(name)
                self.start(dispatch)
                change(root)
                self.exit(dispatch)
                result = self.store.collect_outcome(dispatch["dispatch_id"])
                self.assertEqual(result["state"], "collection_error")
                self.assertEqual(result["observations"][0]["payload"], {})
                self.assertIn(message, result["observations"][0]["error"])
                with self.assertRaises(BlockedError):
                    self.review(dispatch)

    def test_structured_registry_and_missing_declaration(self):
        descriptors = self.cli("outcome", "providers")
        self.assertEqual({item["kind"] for item in descriptors["workspace"]},
                         {"task_dir", "existing_dir", "git_worktree"})
        self.assertEqual({item["kind"] for item in descriptors["collector"]}, {"file_set", "git_diff", "structured"})
        self.assertEqual({item["kind"] for item in descriptors["check"]}, {"contract", "reviewer", "human", "mock"})
        path = self.task("structured", outcome="structured", params={"path": "deliverable.json"})
        dispatch = self.claim("structured")
        self.start(dispatch)
        (path / "deliverable.json").write_text('{"answer":42}')
        self.exit(dispatch, items=[])
        result = self.store.collect_outcome(dispatch["dispatch_id"])
        self.assertEqual(result["state"], "collection_error")
        self.assertIn("omitted", result["observations"][0]["error"])
        self.store.declare_outcome(dispatch["dispatch_id"], "complete", {"items": [{"id": "deliverable"}]},
                                   launch_token=dispatch["launch_token"])
        self.assertEqual(self.read_payload(dispatch)["value"], {"answer": 42})
        self.assertEqual(self.finish(dispatch)["decision"], "accepted")

    def test_existing_dir_read_and_write_are_declared_with_git_status(self):
        repo = self.repo()
        (repo / "one").write_text("pre-existing change")
        for access in ("read", "write"):
            with self.subTest(access=access):
                self.task(access, kind="existing_dir", root=repo, access=access)
                dispatch = self.claim(access)
                self.assertEqual(self.store.get_workspace(access)["claims"][0]["access"], access)
                self.start(dispatch)
                (repo / f"{access}-output").write_text("externally attributable")
                self.exit(dispatch, files=[f"{access}-output"])
                payload = self.read_payload(dispatch)
                self.assertEqual(payload["attribution"], "declared")
                self.assertEqual(payload["access"], access)
                self.assertEqual([change["path"] for change in payload["changes"]], [f"{access}-output"])
                self.assertNotIn("clean", payload)
                self.assertEqual(payload["git_status"]["tracked"], 1)
                self.assertEqual(payload["git_status"]["untracked"], 1 if access == "read" else 2)
                self.finish(dispatch)

    def test_git_first_claim_rejects_dirty_untracked_and_hidden(self):
        repo = self.repo()
        tree = self.linked(repo, "guard")
        (tree / "extra").touch()
        with self.assertRaisesRegex(ConflictError, "clean"):
            self.claim("guard")
        (tree / "extra").unlink()
        (tree / "one").write_text("ordinary tracked change")
        with self.assertRaisesRegex(ConflictError, "clean"):
            self.claim("guard")
        (tree / "one").write_text("one\n")
        self.git(tree, "update-index", "--assume-unchanged", "one")
        self.git(tree, "update-index", "--skip-worktree", "two")
        for file in ("one", "two"):
            with self.subTest(file=file):
                (tree / file).write_text("invisible edit")
                self.assertEqual(self.git(tree, "status", "--porcelain"), b"")
                with self.assertRaisesRegex(ConflictError, "hidden index"):
                    self.claim("guard")
                (tree / file).write_text(f"{file}\n")
        self.assertEqual(self.store.get_workspace("guard")["claims"], [])
        self.claim("guard")

    def test_git_claim_rejects_copied_or_repointed_worktree_links(self):
        repo = self.repo()
        original = self.linked(repo, "original")
        copied = self.root / "copied-checkout"
        copied.mkdir()
        shutil.copy2(original / ".git", copied / ".git")
        self.task("copied", kind="git_worktree", root=copied, outcome="git_diff")
        with self.assertRaisesRegex(ConflictError, "not registered"):
            self.claim("copied")

        repointed = self.linked(repo, "repointed")
        original_link = (repointed / ".git").read_bytes()
        shutil.copy2(original / ".git", repointed / ".git")
        with self.assertRaisesRegex(ConflictError, "shares another worktree"):
            self.claim("repointed")
        (repointed / ".git").write_text(f"gitdir: {repo / '.git'}\n")
        with self.assertRaisesRegex(ConflictError, "shares another worktree"):
            self.claim("repointed")
        (repointed / ".git").write_bytes(original_link)
        self.claim("repointed")

    def test_git_binary_untracked_rename_worker_commit_and_ref_cleanup(self):
        repo = self.repo()
        for mode in ("committed", "uncommitted"):
            with self.subTest(mode=mode):
                tree = self.linked(repo, mode)
                dispatch = self.claim(mode)
                self.start(dispatch)
                (tree / "blob").write_bytes(b"\x00\xffbinary\x00")
                (tree / "old").rename(tree / "new")
                (tree / "two").unlink()
                (tree / "one").write_text("updated\n")
                if mode == "committed":
                    self.git(tree, "add", "-A")
                    self.git(tree, "commit", "-qm", "worker delivery")
                self.exit(dispatch, files=["one"])
                old_index = self.git_index(tree)
                head = self.git(tree, "rev-parse", "HEAD")
                payload = self.read_payload(dispatch)
                self.assertEqual(old_index, self.git_index(tree))
                self.assertEqual(head, self.git(tree, "rev-parse", "HEAD"))
                changes = payload["incremental"]["changes"]
                self.assertEqual({item["path"]: item["status"] for item in changes},
                                 {"blob": "A", "new": "A", "old": "D", "one": "M", "two": "D"})
                self.assertIn("GIT binary patch", payload["incremental"]["patch"])
                self.assertEqual(payload["incremental"], payload["cumulative"])
                self.assertEqual(self.git(repo, "rev-parse", payload["ref"]).decode().strip(), payload["snapshot"])
                self.finish(dispatch)
                if mode == "committed":
                    self.git(repo, "gc", "--prune=now")
                    self.assertEqual(self.git(repo, "rev-parse", payload["ref"]).decode().strip(), payload["snapshot"])
                    removed = remove_worktree(self.store, f"worktree-{mode}", confirm=True)
                else:
                    self.git(tree, "add", "-A")
                    self.git(tree, "commit", "-qm", "preserve checkout contents")
                    self.git(repo, "worktree", "remove", str(tree))
                    removed = reconcile_worktree(self.store, f"worktree-{mode}")
                self.assertEqual(removed["removed_delivery_refs"], [payload["ref"]])
                self.assertEqual(self.git(repo, "show-ref", "--verify", "--quiet", payload["ref"], code=1), b"")

    def test_git_retry_incremental_and_cumulative(self):
        repo = self.repo()
        tree = self.linked(repo, "retry")
        first = self.claim("retry")
        self.start(first)
        (tree / "first").write_text("partial")
        self.exit(first, completion="partial")
        first_payload = self.read_payload(first)
        self.store.reject_dispatch(first["dispatch_id"], reason="needs continuation")
        self.store.release_workspace("retry", first["dispatch_id"], first["generation"])

        second = self.claim("retry", "retry-second")
        self.start(second)
        (tree / "second").write_text("remaining")
        self.exit(second)
        payload = self.read_payload(second)
        self.assertEqual(payload["base"], first_payload["base"])
        self.assertEqual(payload["start"], first_payload["snapshot"])
        self.assertEqual([c["path"] for c in payload["incremental"]["changes"]], ["second"])
        self.assertEqual([c["path"] for c in payload["cumulative"]["changes"]], ["first", "second"])
        self.finish(second)

    def test_gitlink_and_unmerged_are_collection_errors(self):
        repo = self.repo()
        for name in ("gitlink", "unmerged"):
            with self.subTest(name=name):
                tree = self.linked(repo, name)
                dispatch = self.claim(name)
                self.start(dispatch)
                if name == "gitlink":
                    head = self.git(tree, "rev-parse", "HEAD").decode().strip()
                    self.git(tree, "update-index", "--add", "--cacheinfo", f"160000,{head},submodule")
                else:
                    oid = self.git(tree, "rev-parse", "HEAD:one").strip()
                    self.git(tree, "update-index", "--force-remove", "--", "one")
                    self.git(tree, "update-index", "--index-info", data=b"100644 " + oid + b" 1\tone\n")
                self.exit(dispatch)
                result = self.store.collect_outcome(dispatch["dispatch_id"])
                self.assertEqual(result["state"], "collection_error")
                self.assertIn(name, result["observations"][0]["error"])
                self.assertEqual(result["observations"][0]["payload"], {})

    def test_cumulative_merge_and_target_drift_leave_target_untouched(self):
        repo = self.repo()
        keys = []
        for name, file in (("left", "one"), ("right", "two"), ("collision", "one")):
            tree = self.linked(repo, name)
            dispatch = self.claim(name)
            self.start(dispatch)
            (tree / file).write_text(name + "\n")
            self.exit(dispatch)
            self.read_payload(dispatch)
            keys.append(dispatch["dispatch_id"])
            if name == "left":
                self.cli("outcome", "merge-check", *keys, "--target", "main")
                with self.assertRaisesRegex(BlockedError, "accepted"):
                    self.store.merge_check_outcomes(keys, target="main", integrate=True)
                gate = self.store.create_gate(name, "Integrate?", options=["yes", "no"])
                with self.assertRaisesRegex(BlockedError, "resolved gates"):
                    self.store.merge_check_outcomes(keys, target="main", integrate=True)
                self.store.resolve_gate(gate["gate_id"], "yes")
            self.finish(dispatch)
        left, right, collision = keys
        (repo / "two").write_text("target has a staged edit\n")
        self.git(repo, "add", "two")
        (repo / "one").write_text("target has an unstaged edit\n")
        (repo / "untracked").write_text("target untracked")

        def target_state():
            return (self.git(repo, "rev-parse", "refs/heads/main"), self.git_index(repo),
                    [(repo / file).read_bytes() for file in ("one", "two", "untracked")])

        original = target_state()
        clean = self.cli("outcome", "merge-check", left, right, "--target", "main")
        self.assertTrue(clean["clean"])
        self.assertEqual(len(clean["steps"]), 2)
        merged = clean["steps"][-1]["tree"]
        self.assertEqual(self.git(repo, "show", f"{merged}:one"), b"left\n")
        self.assertEqual(self.git(repo, "show", f"{merged}:two"), b"right\n")
        self.assertTrue(self.store.merge_check_outcomes([collision], target="main")["clean"])
        conflict = self.store.merge_check_outcomes([left, collision], target="main")
        self.assertFalse(conflict["clean"])
        self.assertEqual(conflict["steps"][-1]["conflicts"], ["one"])
        with self.assertRaisesRegex(BlockedError, "clean merge-check"):
            self.store.merge_check_outcomes([left, collision], target="main", integrate=True)
        accepted = self.cli("outcome", "integrate", left, right, "--target", "main")
        self.assertEqual(accepted["integration_gate"], "passed")
        self.assertEqual(target_state(), original)

        self.git(repo, "commit", "-qm", "target moved")
        changed = target_state()
        with self.assertRaisesRegex(ConflictError, "target or delivery drifted"):
            self.store.merge_check_outcomes([left, right], target="main", integrate=True)
        self.assertEqual(target_state(), changed)


if __name__ == "__main__":
    unittest.main()
