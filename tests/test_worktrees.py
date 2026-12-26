"""Tests for Batch 5 Deliverable 2: local Git worktree write isolation, worker integration, and v11 migration."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import threading
import unittest
from unittest import mock

from mao import registry
from mao.db import MaoStore, _SCHEMA_STATEMENTS
from mao.errors import ConflictError, MaoError
from mao.models import DEFAULT_STALL_TIMEOUT_SEC, DEFAULT_TIMEOUT_SEC, SCHEMA_VERSION
from mao.worktrees import claim_worktree, retain_worktree
from mao.task_profiles import render_profile
from tests.dispatch_fixtures import claim_receipt, finish_report, new_dispatch
from tests.test_general_routing import RoutingTest
from tests.test_selector import BUILD, add, empty


def _clean_coordinator_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in ("MAO_DISPATCH_ID", "MAO_TASK_ID", "MAO_LAUNCH_TOKEN"):
        env.pop(key, None)
    return env


def _git(cwd: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def _init_git_repo(path: Path) -> str:
    """Create a disposable local git repo with one commit; return its default branch name."""
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init")
    _git(path, "config", "user.name", "Test Coordinator")
    _git(path, "config", "user.email", "coordinator@example.test")
    (path / "README.txt").write_text("base\n", encoding="utf-8")
    _git(path, "add", "README.txt")
    _git(path, "commit", "-m", "initial commit")
    return _git(path, "rev-parse", "--abbrev-ref", "HEAD")


class WorktreeIsolationTest(RoutingTest):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, _clean_coordinator_env(), clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.store = MaoStore(self.state)
        self.store.create_run("batch5-wt", run_id="run")
        self.repo = self.root / "repo"
        self.default_branch = _init_git_repo(self.repo)
        self.wt_base = self.root / "worktrees"
        self.wt_base.mkdir()

    def _new_task(self, slug: str) -> tuple[str, Path]:
        tdir = self.root / f"task-{slug}"
        tdir.mkdir(parents=True, exist_ok=True)
        brief = tdir / "TASK.md"
        brief.write_text("# task brief\n", encoding="utf-8")
        task = self.store.create_task("run", slug, str(brief), task_dir=str(tdir))
        return task["task_id"], tdir

    def test_create_list_show_and_clean_remove_retains_branch(self):
        dest = self.wt_base / "wt-a"
        created = self.cli(
            "worktree", "create", "--id", "wt-a", "--repo", str(self.repo),
            "--path", str(dest), "--branch", "feat-a",
        )
        self.assertEqual(created["worktree_id"], "wt-a")
        self.assertEqual(created["branch"], "feat-a")
        self.assertEqual(created["status"], "active")
        self.assertTrue(created["path_exists"])
        self.assertTrue((Path(created["worktree_path"]) / "README.txt").is_file())

        listed = self.cli("worktree", "list", "--repo", str(self.repo))["worktrees"]
        self.assertEqual([w["worktree_id"] for w in listed], ["wt-a"])
        shown = self.cli("worktree", "show", "wt-a")
        self.assertEqual(shown["worktree_path"], created["worktree_path"])

        # Remove requires explicit --confirm.
        err = self.cli("worktree", "remove", "wt-a", code=2)
        self.assertEqual(err["details"]["reason"], "confirmation_required")
        self.assertTrue(Path(created["worktree_path"]).is_dir())

        # Clean remove with --confirm removes checkout directory, updates registry, and retains git branch.
        removed = self.cli("worktree", "remove", "wt-a", "--confirm")
        self.assertEqual(removed["status"], "removed")
        self.assertTrue(removed["branch_retained"])
        self.assertFalse(Path(created["worktree_path"]).exists())
        # Branch still exists in git repo!
        ref_check = subprocess.run(
            ["git", "show-ref", "--verify", "--quiet", "refs/heads/feat-a"],
            cwd=str(self.repo),
            check=False,
        )
        self.assertEqual(ref_check.returncode, 0)

    def test_non_git_and_remote_rejected_honestly(self):
        plain_dir = self.root / "not-a-repo"
        plain_dir.mkdir()
        err_ng = self.cli(
            "worktree", "create", "--repo", str(plain_dir),
            "--path", str(self.wt_base / "wt-ng"), "--branch", "feat-ng", code=2,
        )
        self.assertEqual(err_ng["details"]["reason"], "not_git_repo")

        for remote_url in (
            "https://example.com/org/repo.git",
            "git@example.com:org/repo.git",
            "ssh://host/srv/repo.git",
        ):
            err_rem = self.cli(
                "worktree", "create", "--repo", remote_url,
                "--path", str(self.wt_base / "wt-rem"), "--branch", "feat-rem", code=2,
            )
            self.assertEqual(err_rem["details"]["reason"], "remote_not_supported")

        err_host = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-host"), "--branch", "feat-host",
            "--host", "ubuntu-box", code=2,
        )
        self.assertEqual(err_host["details"]["reason"], "remote_not_supported")

    def test_path_escape_symlink_inside_repo_and_nonempty_rejected(self):
        # 1. '..' traversal rejected.
        err_trav = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(self.wt_base) + "/../escape-wt", "--branch", "feat-trav", code=2,
        )
        self.assertEqual(err_trav["details"]["reason"], "path_traversal")

        # 2. Symlink parent escape rejected (exit 7 SafetyError).
        outside = self.root / "outside-target"
        outside.mkdir()
        sym_parent = self.wt_base / "sym-parent"
        sym_parent.symlink_to(outside)
        err_sym_p = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(sym_parent / "wt-child"), "--branch", "feat-sym-p", code=7,
        )
        self.assertEqual(err_sym_p["details"]["reason"], "symlink_escape")

        # 3. Symlink destination itself rejected (exit 7 SafetyError).
        sym_dest = self.wt_base / "sym-dest"
        sym_dest.symlink_to(outside)
        err_sym_d = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(sym_dest), "--branch", "feat-sym-d", code=7,
        )
        self.assertEqual(err_sym_d["details"]["reason"], "symlink_escape")

        # 4. Destination inside source repo rejected.
        err_in = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(self.repo / "nested-wt"), "--branch", "feat-in", code=2,
        )
        self.assertEqual(err_in["details"]["reason"], "inside_source_repo")

        # 5. Destination inside state_dir rejected.
        err_st = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(self.state / "wt-state"), "--branch", "feat-st", code=2,
        )
        self.assertEqual(err_st["details"]["reason"], "inside_state_dir")

        # 6. Non-empty destination rejected.
        nonempty = self.wt_base / "nonempty"
        nonempty.mkdir()
        (nonempty / "file.txt").write_text("occupied", encoding="utf-8")
        err_ne = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(nonempty), "--branch", "feat-ne", code=5,
        )
        self.assertEqual(err_ne["details"]["reason"], "destination_not_empty")

    def test_branch_already_checked_out_and_option_injection_rejected(self):
        # Default branch is already checked out in source repo.
        err_head = self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-main"), "--branch", self.default_branch,
            "--existing-branch", code=5,
        )
        self.assertEqual(err_head["details"]["reason"], "branch_already_checked_out")

        # Branch checked out in wt-1 cannot be checked out again in wt-2.
        self.cli(
            "worktree", "create", "--id", "wt-1", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-1"), "--branch", "feat-shared",
        )
        err_dup = self.cli(
            "worktree", "create", "--id", "wt-2", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-2"), "--branch", "feat-shared",
            "--existing-branch", code=5,
        )
        self.assertEqual(err_dup["details"]["reason"], "branch_already_checked_out")

        # Leading '-' option injection on branch or base rejected.
        self.cli(
            "worktree", "create", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-opt"), "--branch=--force", code=2,
        )

    def test_single_writer_claim_concurrency_release_mismatch_and_stale(self):
        self.cli(
            "worktree", "create", "--id", "wt-lock", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-lock"), "--branch", "feat-lock",
        )
        t1, _ = self._new_task("writer-1")
        t2, _ = self._new_task("writer-2")

        # First claim succeeds; same owner replay is idempotent.
        c1 = self.cli("worktree", "claim", "wt-lock", "--task", t1, "--principal", "alice")
        self.assertFalse(c1["replayed"])
        c1_again = self.cli("worktree", "claim", "wt-lock", "--task", t1, "--principal", "alice")
        self.assertTrue(c1_again["replayed"])
        self.assertEqual(c1_again["claim_id"], c1["claim_id"])

        # Competing writer claim rejected.
        err_comp = self.cli("worktree", "claim", "wt-lock", "--task", t2, "--principal", "bob", code=5)
        self.assertEqual(err_comp["details"]["reason"], "worktree_already_claimed")

        # Release by wrong owner rejected.
        err_rel = self.cli("worktree", "release", "wt-lock", "--task", t2, "--principal", "bob", code=5)
        self.assertEqual(err_rel["details"]["reason"], "owner_mismatch")

        # Mark stale -> competing claim STILL rejected (no silent stealing!).
        st = self.cli("worktree", "mark-stale", "wt-lock", "--reason", "writer crashed")
        self.assertEqual(st["status"], "stale")
        self.assertIsNotNone(st["stale_claim"])
        err_steal = self.cli("worktree", "claim", "wt-lock", "--task", t2, "--principal", "bob", code=5)
        self.assertIn(err_steal["details"]["reason"], ("worktree_stale", "stale_claim_present"))

        # Explicit stale release clears stale claim and allows concurrent race test.
        rel_stale = self.cli("worktree", "release", "wt-lock", "--stale", "--reason", "confirmed dead")
        self.assertEqual(rel_stale["status"], "released")

        # Concurrent competing claim race: exactly 1 winner, 1 loser.
        barrier = threading.Barrier(2, timeout=5)

        def race(owner_args):
            barrier.wait()
            try:
                res = claim_worktree(self.store, "wt-lock", **owner_args)
                return "claimed" if not res["replayed"] else "replayed"
            except ConflictError as exc:
                return exc.details.get("reason")

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(
                pool.map(
                    race,
                    [{"task_id": t1, "principal_id": "alice"}, {"task_id": t2, "principal_id": "bob"}],
                )
            )
        self.assertCountEqual(outcomes, ["claimed", "worktree_already_claimed"])

    def test_dirty_untracked_active_retained_remove_refusals_and_git_failure_rollback(self):
        wt = self.cli(
            "worktree", "create", "--id", "wt-clean", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-clean"), "--branch", "feat-clean",
        )
        wt_path = Path(wt["worktree_path"])
        t1, _ = self._new_task("rm-owner")

        # Active claim blocks remove.
        self.cli("worktree", "claim", "wt-clean", "--task", t1)
        err_act = self.cli("worktree", "remove", "wt-clean", "--confirm", code=5)
        self.assertEqual(err_act["details"]["reason"], "active_writer_claim")
        self.cli("worktree", "release", "wt-clean", "--task", t1)

        # Retained flag blocks remove until cleared.
        self.cli("worktree", "retain", "wt-clean", "--reason", "keep for manual audit")
        err_ret = self.cli("worktree", "remove", "wt-clean", "--confirm", code=5)
        self.assertEqual(err_ret["details"]["reason"], "worktree_retained")
        self.cli("worktree", "retain", "wt-clean", "--clear")

        # Untracked file blocks remove.
        untracked = wt_path / "stray.txt"
        untracked.write_text("untracked", encoding="utf-8")
        err_ut = self.cli("worktree", "remove", "wt-clean", "--confirm", code=5)
        self.assertEqual(err_ut["details"]["reason"], "dirty_worktree")
        untracked.unlink()

        # Modified tracked file blocks remove.
        (wt_path / "README.txt").write_text("modified\n", encoding="utf-8")
        err_mod = self.cli("worktree", "remove", "wt-clean", "--confirm", code=5)
        self.assertEqual(err_mod["details"]["reason"], "dirty_worktree")
        (wt_path / "README.txt").write_text("base\n", encoding="utf-8")

        # If git worktree remove fails, registry MUST remain active (no premature update).
        fake_fail = subprocess.CompletedProcess(
            args=["git", "worktree", "remove"], returncode=1, stdout="", stderr="simulated git lock error"
        )
        real_run_git = __import__("mao.worktrees", fromlist=["_run_git"])._run_git

        def intercept(args, **kwargs):
            if args[:2] == ["worktree", "remove"]:
                return fake_fail
            return real_run_git(args, **kwargs)

        with mock.patch("mao.worktrees._run_git", side_effect=intercept):
            err_git = self.cli("worktree", "remove", "wt-clean", "--confirm", code=1)
        self.assertEqual(err_git["details"]["reason"], "git_remove_failed")
        self.assertEqual(self.cli("worktree", "show", "wt-clean")["status"], "active")

        # Clean remove now succeeds.
        removed = self.cli("worktree", "remove", "wt-clean", "--confirm")
        self.assertEqual(removed["status"], "removed")

    def test_contract_root_in_worktree_and_tree_drift(self):
        wt = self.cli(
            "worktree", "create", "--id", "wt-contract", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-contract"), "--branch", "feat-contract",
        )
        wt_path = Path(wt["worktree_path"])
        t1, _ = self._new_task("wt-c")
        d1 = new_dispatch(self.store, t1, dispatch_id="wt-c-01")["dispatch_id"]
        spec_path = self.root / "wt-contract-spec.json"
        spec_path.write_text(
            json.dumps(
                {
                    "risk": "low",
                    "protected_paths": ["README.txt"],
                    "checks": [
                        {
                            "argv": [
                                sys.executable,
                                "-c",
                                "from pathlib import Path; raise SystemExit(not Path('done.txt').exists())",
                            ]
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        self.cli(
            "contract", "create", "--id", "c-wt", "--task", t1,
            "--root", str(wt_path), "--spec-file", str(spec_path),
        )
        (wt_path / "done.txt").write_text("ok\n", encoding="utf-8")
        claim_receipt(self.store, d1, summary="completed in worktree")
        verified = self.cli("contract", "verify", "c-wt", "--dispatch", d1)
        self.assertEqual(verified["verdict"], "verified")

        # Tree Drift inside worktree downgrades to unverified on recheck.
        (wt_path / "extra.txt").write_text("post-verify edit\n", encoding="utf-8")
        rechecked = self.cli("contract", "recheck", "c-wt")
        self.assertEqual(rechecked["verdict"], "unverified")
        self.assertIn("tree_drift", rechecked["reasons"])

    def _bind_checkout(self, task_id, workspace_id, worktree_path, *, writable=False):
        self.store.register_workspace(workspace_id, "git_worktree", str(worktree_path))
        spec = render_profile("coding", workspace_id)
        if not writable:
            spec.pop("profile")
            spec["workspace"]["access"] = "read"
        return self.store.set_task_spec(task_id, spec)

    def test_worker_uses_frozen_checkout_and_keeps_claim_after_exit(self):
        wt = self.cli(
            "worktree", "create", "--id", "wt-wrk", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-wrk"), "--branch", "feat-wrk",
        )
        workspace = wt["worktree_path"]
        first, _ = self._new_task("wt-run-1")
        second, _ = self._new_task("wt-run-2")
        for task_id in (first, second):
            self._bind_checkout(task_id, "wt-wrk", workspace)
        vargs = ("--agent", "generic", "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass")
        dry = self.cli("worker", "start", "--task", first, "--dry-run", *vargs)
        self.assertEqual(dry["launch_spec"]["workdir"], workspace)
        self.assertEqual(self.store.get_workspace("wt-wrk")["claims"], [])
        self.cli("worker", "start", "--task", first, "--workdir", str(self.root), "--dry-run", *vargs, code=5)
        started = self.cli("worker", "start", "--task", first, "--wait", *vargs)
        dispatch = started["dispatch"]
        key = dispatch["dispatch_id"]
        self.assertTrue(started["process_exited"])
        self.assertEqual(dispatch["status"], "unverified")
        self.cli("worker", "start", "--task", second, *vargs, code=5)
        self.cli("worktree", "remove", "wt-wrk", "--confirm", code=5)
        self.cli("worktree", "claim", "wt-wrk", "--task", second, code=5)
        self.cli("dispatch", "reject", key, "--reason", "Finish the fixture")
        self.cli("workspace", "release", "wt-wrk", "--dispatch", key, "--generation", str(dispatch["generation"]))
        claimed = self.cli("worktree", "claim", "wt-wrk", "--task", second)
        self.assertEqual(claimed["status"], "active")
        self.assertEqual(self.store.list_dispatches(task_id=second), [])

    def test_unverifiable_worktree_writer_cannot_be_released(self):
        self.cli(
            "worktree", "create", "--id", "wt-w1", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w1"), "--branch", "feat-w1",
        )
        # Uncertain/unverifiable bound worker remains fenced even after mark-stale.
        t2, _ = self._new_task("w1-uncertain")
        disp = new_dispatch(self.store, t2, dispatch_id="w1-unc-01")
        d2 = disp["dispatch_id"]
        self.store.register_worker(
            d2, adapter="claude", workdir=disp["task_dir"], command=["fixture"],
            log_file=str(self.store.state_dir / f"{d2}.log"), status="exited",
        )
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute(
                "UPDATE workers SET termination_reason = 'supervisor_crashed', exit_confirmed_at = NULL "
                "WHERE dispatch_id = ?",
                (d2,),
            )
            conn.commit()
        self.cli("worktree", "claim", "wt-w1", "--task", t2, "--dispatch", d2)
        self.cli("worktree", "mark-stale", "wt-w1", "--reason", "uncertain crash")
        err_unc = self.cli(
            "worktree", "release", "wt-w1", "--stale", "--reason", "try clear uncertain", code=5
        )
        self.assertEqual(err_unc["details"]["reason"], "bound_worker_unverifiable")

    def test_outcome_settlement_leaves_other_worktree_claims_alone(self):
        self.cli(
            "worktree", "create", "--id", "manual", "--repo", str(self.repo),
            "--path", str(self.wt_base / "manual"), "--branch", "feat-manual",
        )
        task_id, _ = self._new_task("other-claim")
        dispatch = new_dispatch(self.store, task_id)
        claim = self.cli("worktree", "claim", "manual", "--task", task_id, "--dispatch", dispatch["dispatch_id"])
        finish_report(self.store, dispatch)
        shown = self.cli("worktree", "show", "manual")
        self.assertEqual(shown["active_claim"]["claim_id"], claim["claim_id"])
        self.cli("worktree", "remove", "manual", "--confirm", code=5)

    def test_w2_remove_commits_removing_state_blocking_concurrent_claim_and_retain(self):
        self.cli(
            "worktree", "create", "--id", "wt-w2", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w2"), "--branch", "feat-w2",
        )
        t1, _ = self._new_task("w2-race")
        real_run_git = __import__("mao.worktrees", fromlist=["_run_git"])._run_git
        interleaved_results: dict[str, str] = {}

        def intercept(args, **kwargs):
            if args[:2] == ["worktree", "remove"]:
                # Deterministic interleaving right before real git worktree remove:
                # both claim and retain MUST be blocked by persisted 'removing' state!
                try:
                    claim_worktree(self.store, "wt-w2", task_id=t1)
                    interleaved_results["claim"] = "unexpected_success"
                except ConflictError as exc:
                    interleaved_results["claim"] = str(exc.details.get("reason"))
                try:
                    retain_worktree(self.store, "wt-w2", reason="late retain")
                    interleaved_results["retain"] = "unexpected_success"
                except ConflictError as exc:
                    interleaved_results["retain"] = str(exc.details.get("reason"))
            return real_run_git(args, **kwargs)

        with mock.patch("mao.worktrees._run_git", side_effect=intercept):
            removed = self.cli("worktree", "remove", "wt-w2", "--confirm")

        self.assertEqual(interleaved_results["claim"], "worktree_removing")
        self.assertEqual(interleaved_results["retain"], "worktree_removing")
        self.assertEqual(removed["status"], "removed")
        self.assertFalse(removed["retained"])
        self.assertIsNone(removed["active_claim"])

    def test_w3_symlink_swap_nested_overlap_renamed_branch_and_branch_mismatch(self):
        # 1. Symlink swap to main checkout rejected on dry-run, claim, and remove.
        wt = self.cli(
            "worktree", "create", "--id", "wt-w3-sym", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w3-sym"), "--branch", "feat-w3-sym",
        )
        wt_path = Path(wt["worktree_path"])
        moved = self.root / "moved-wt-w3-sym"
        wt_path.rename(moved)
        wt_path.symlink_to(self.repo)
        t1, _ = self._new_task("w3-sym-task")
        err_cl = self.cli("worktree", "claim", "wt-w3-sym", "--task", t1, code=7)
        self.assertEqual(err_cl["details"]["reason"], "symlink_escape")
        err_rm = self.cli("worktree", "remove", "wt-w3-sym", "--confirm", code=7)
        self.assertEqual(err_rm["details"]["reason"], "symlink_escape")
        # Restore original directory before cleanup.
        wt_path.unlink()
        moved.rename(wt_path)

        # 2. Nested / overlapping worktree roots rejected.
        parent_dest = self.wt_base / "wt-parent"
        self.cli(
            "worktree", "create", "--id", "wt-parent", "--repo", str(self.repo),
            "--path", str(parent_dest), "--branch", "feat-parent",
        )
        err_nest = self.cli(
            "worktree", "create", "--id", "wt-nested", "--repo", str(self.repo),
            "--path", str(parent_dest / "child-wt"), "--branch", "feat-nested", code=5,
        )
        self.assertEqual(err_nest["details"]["reason"], "worktree_path_overlap")

        # 3. Renamed branch rejected on claim and honestly reported (branch_retained=False) on remove.
        wt_br = self.cli(
            "worktree", "create", "--id", "wt-w3-br", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w3-br"), "--branch", "feat-orig",
        )
        _git(Path(wt_br["worktree_path"]), "branch", "-m", "feat-orig", "feat-renamed")
        err_bm = self.cli("worktree", "claim", "wt-w3-br", "--task", t1, code=5)
        self.assertEqual(err_bm["details"]["reason"], "worktree_branch_mismatch")
        rm_br = self.cli("worktree", "remove", "wt-w3-br", "--confirm")
        self.assertFalse(rm_br["branch_retained"])
        self.assertEqual(rm_br["checked_out_branch"], "feat-renamed")
        self.assertTrue(rm_br["checked_out_branch_retained"])

    def test_w4_ignored_files_block_removal_and_survive(self):
        exclude_file = self.repo / ".git" / "info" / "exclude"
        exclude_file.parent.mkdir(parents=True, exist_ok=True)
        exclude_file.write_text("saved.local\n", encoding="utf-8")

        wt = self.cli(
            "worktree", "create", "--id", "wt-w4", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w4"), "--branch", "feat-w4",
        )
        wt_path = Path(wt["worktree_path"])
        ignored_file = wt_path / "saved.local"
        ignored_file.write_text("local-only artifact\n", encoding="utf-8")

        err_ign = self.cli("worktree", "remove", "wt-w4", "--confirm", code=5)
        self.assertEqual(err_ign["details"]["reason"], "dirty_worktree")
        self.assertGreaterEqual(err_ign["details"]["ignored_count"], 1)
        self.assertTrue(ignored_file.is_file())
        self.assertEqual(ignored_file.read_text(encoding="utf-8"), "local-only artifact\n")

        ignored_file.unlink()
        rm_ok = self.cli("worktree", "remove", "wt-w4", "--confirm")
        self.assertEqual(rm_ok["status"], "removed")

    def test_w5_partial_git_and_sqlite_failure_recovery_and_dirty_preservation(self):
        # 1. Failing post-checkout hook leaving clean worktree is compensated cleanly (no stray dir or row).
        hook_path = self.repo / ".git" / "hooks" / "post-checkout"
        hook_path.parent.mkdir(parents=True, exist_ok=True)
        hook_path.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        os.chmod(hook_path, 0o755)

        clean_dest = self.wt_base / "wt-w5-clean-hook"
        err_clean = self.cli(
            "worktree", "create", "--id", "wt-w5-clean", "--repo", str(self.repo),
            "--path", str(clean_dest), "--branch", "feat-w5-clean", code=1,
        )
        self.assertEqual(err_clean["details"]["reason"], "git_worktree_add_failed")
        self.assertTrue(err_clean["details"]["cleaned_up"])
        self.assertFalse(clean_dest.exists())
        self.cli("worktree", "show", "wt-w5-clean", code=3)

        # 2. Failing post-checkout hook leaving a DIRTY checkout preserves files & marks reconcile_needed.
        hook_path.write_text("#!/bin/sh\necho dirty > hook-artifact.txt\nexit 1\n", encoding="utf-8")
        os.chmod(hook_path, 0o755)
        dirty_dest = self.wt_base / "wt-w5-dirty-hook"
        err_dirty = self.cli(
            "worktree", "create", "--id", "wt-w5-dirty", "--repo", str(self.repo),
            "--path", str(dirty_dest), "--branch", "feat-w5-dirty", code=1,
        )
        self.assertEqual(err_dirty["details"]["reason"], "git_worktree_add_partial")
        self.assertTrue((dirty_dest / "hook-artifact.txt").is_file())
        shown_dirty = self.cli("worktree", "show", "wt-w5-dirty")
        self.assertEqual(shown_dirty["status"], "reconcile_needed")
        self.assertTrue(shown_dirty["reconcile_required"])
        rec_dirty = self.cli("worktree", "reconcile", "wt-w5-dirty")
        self.assertEqual(rec_dirty["status"], "active")
        self.assertTrue((dirty_dest / "hook-artifact.txt").is_file())
        hook_path.unlink()

        # 3. Simulated SQLite failure after git worktree remove leaves 'removing' (never 'active') and reconciles.
        wt_db = self.cli(
            "worktree", "create", "--id", "wt-w5-db", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w5-db"), "--branch", "feat-w5-db",
        )
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute(
                "CREATE TRIGGER fail_wt_removed BEFORE UPDATE ON worktrees "
                "WHEN NEW.status = 'removed' "
                "BEGIN SELECT RAISE(ABORT, 'simulated sqlite write failure'); END;"
            )
            conn.commit()
        try:
            self.cli("worktree", "remove", "wt-w5-db", "--confirm", code=1)
        finally:
            with closing(sqlite3.connect(self.store.db_path)) as conn:
                conn.execute("DROP TRIGGER IF EXISTS fail_wt_removed")
                conn.commit()

        self.assertFalse(Path(wt_db["worktree_path"]).exists())
        shown_rm = self.cli("worktree", "show", "wt-w5-db")
        self.assertEqual(shown_rm["status"], "removing")
        self.assertTrue(shown_rm["reconcile_required"])
        t1, _ = self._new_task("w5-blocked-claim")
        self.cli("worktree", "claim", "wt-w5-db", "--task", t1, code=5)
        rec_rm = self.cli("worktree", "reconcile", "wt-w5-db")
        self.assertEqual(rec_rm["status"], "removed")
        self.assertEqual(rec_rm["reconcile_action"], "finalized_removed")

    def test_spawn_failure_keeps_checkout_claim_until_rejection(self):
        wt = self.cli(
            "worktree", "create", "--id", "wt-w6", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w6"), "--branch", "feat-w6",
        )
        t1, _ = self._new_task("w6-missing-bin")
        t2, _ = self._new_task("w6-next-writer")
        self._bind_checkout(t1, "wt-w6", wt["worktree_path"])
        res = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic", "--wait", "--timeout", "15",
            "--cmd", "/nonexistent/mao-missing-executable-xyz",
        )
        self.assertEqual(res["worker"]["termination_reason"], "spawn_failed")
        self.assertIsNotNone(res["worker"]["exit_confirmed_at"])
        dispatch = res["dispatch"]
        self.cli("worktree", "claim", "wt-w6", "--task", t2, code=5)
        self.cli("dispatch", "reject", dispatch["dispatch_id"], "--reason", "Executable is unavailable")
        self.cli("workspace", "release", "wt-w6", "--dispatch", dispatch["dispatch_id"],
                 "--generation", str(dispatch["generation"]))
        self.assertEqual(self.cli("worktree", "claim", "wt-w6", "--task", t2)["status"], "active")

    def test_s1_remote_url_userinfo_redacted_from_errors(self):
        for secret_url, secret_token in (
            ("https://alice:super-secret-pass@example.com/org/repo.git", "super-secret-pass"),
            ("ssh://bob:synthetic-tok-999@host/srv/repo.git", "synthetic-tok-999"),
        ):
            err = self.cli(
                "worktree", "create", "--repo", secret_url,
                "--path", str(self.wt_base / "wt-s1"), "--branch", "feat-s1", code=2,
            )
            self.assertEqual(err["details"]["reason"], "remote_not_supported")
            serialized = json.dumps(err)
            self.assertNotIn(secret_token, serialized)
            self.assertNotIn("alice:", serialized)
            self.assertNotIn("bob:", serialized)

    # ---- Fix round 2 regressions (W2-W5) ----

    def test_w2_reconcile_refused_while_removal_in_flight_and_cannot_restore_claimable_row(self):
        from mao import worktrees as wt_mod

        wt = self.cli(
            "worktree", "create", "--id", "wt-w2r", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w2r"), "--branch", "feat-w2r",
        )
        t1, _ = self._new_task("w2r-race")
        real_run_git = wt_mod._run_git
        seen: dict[str, str] = {}

        def intercept(args, **kwargs):
            if args[:2] == ["worktree", "remove"]:
                # Reproduced interleaving: reconcile, claim, retain right before real git removal.
                try:
                    wt_mod.reconcile_worktree(self.store, "wt-w2r")
                    seen["reconcile"] = "unexpected_success"
                except ConflictError as exc:
                    seen["reconcile"] = str(exc.details.get("reason"))
                try:
                    claim_worktree(self.store, "wt-w2r", task_id=t1)
                    seen["claim"] = "unexpected_success"
                except ConflictError as exc:
                    seen["claim"] = str(exc.details.get("reason"))
                try:
                    retain_worktree(self.store, "wt-w2r", reason="late retain")
                    seen["retain"] = "unexpected_success"
                except ConflictError as exc:
                    seen["retain"] = str(exc.details.get("reason"))
            return real_run_git(args, **kwargs)

        with mock.patch("mao.worktrees._run_git", side_effect=intercept):
            removed = self.cli("worktree", "remove", "wt-w2r", "--confirm")

        self.assertEqual(seen["reconcile"], "worktree_operation_in_progress")
        self.assertEqual(seen["claim"], "worktree_removing")
        self.assertEqual(seen["retain"], "worktree_removing")
        self.assertEqual(removed["status"], "removed")
        self.assertFalse(Path(wt["worktree_path"]).exists())
        shown = self.cli("worktree", "show", "wt-w2r")
        self.assertEqual(shown["status"], "removed")
        self.assertFalse(shown["retained"])
        self.assertIsNone(shown["active_claim"])

    def test_w2_remove_finalization_checks_row_count(self):
        from mao import worktrees as wt_mod

        self.cli(
            "worktree", "create", "--id", "wt-w2f", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w2f"), "--branch", "feat-w2f",
        )
        real_run_git = wt_mod._run_git

        def intercept(args, **kwargs):
            res = real_run_git(args, **kwargs)
            if args[:2] == ["worktree", "remove"]:
                # Out-of-band writer (bypassing every API guard) flips the row mid-operation.
                with closing(sqlite3.connect(self.store.db_path)) as conn:
                    conn.execute("UPDATE worktrees SET status = 'active' WHERE worktree_id = 'wt-w2f'")
                    conn.commit()
            return res

        with mock.patch("mao.worktrees._run_git", side_effect=intercept):
            err = self.cli("worktree", "remove", "wt-w2f", "--confirm", code=1)
        self.assertEqual(err["details"]["reason"], "worktree_finalize_conflict")
        self.assertTrue(err["details"]["reconcile_required"])
        self.assertEqual(err["details"]["observed_status"], "active")

    @unittest.skipIf(sys.platform.startswith("win"), "POSIX advisory locks")
    def test_w2_w5_reconcile_recovers_only_after_operation_owner_crashes(self):
        from mao import worktrees as wt_mod

        wt = self.cli(
            "worktree", "create", "--id", "wt-w2c", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w2c"), "--branch", "feat-w2c",
        )
        # Simulate a remover that committed 'removing' and then crashed before touching Git.
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.execute("UPDATE worktrees SET status = 'removing' WHERE worktree_id = 'wt-w2c'")
            conn.commit()
        lock_path = Path(self.store.state_dir) / "locks" / "worktree-wt-w2c.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        holder = subprocess.Popen(
            [
                sys.executable, "-c",
                "import fcntl, os, sys, time\n"
                f"fd = os.open({str(lock_path)!r}, os.O_RDWR | os.O_CREAT, 0o600)\n"
                "fcntl.flock(fd, fcntl.LOCK_EX)\n"
                "sys.stdout.write('locked\\n'); sys.stdout.flush()\n"
                "time.sleep(120)\n",
            ],
            stdout=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            text=True,
        )
        try:
            self.assertEqual(holder.stdout.readline().strip(), "locked")
            # Live owner: reconcile refuses and leaves the row untouched.
            with self.assertRaises(ConflictError) as ctx:
                wt_mod.reconcile_worktree(self.store, "wt-w2c")
            self.assertEqual(ctx.exception.details["reason"], "worktree_operation_in_progress")
            self.assertEqual(self.cli("worktree", "show", "wt-w2c")["status"], "removing")
        finally:
            holder.kill()
            holder.wait(timeout=10)
            if holder.stdout is not None:
                holder.stdout.close()
        # Owner crashed (kernel dropped the lock): reconcile recovers the interrupted operation.
        rec = self.cli("worktree", "reconcile", "wt-w2c")
        self.assertEqual(rec["reconcile_action"], "restored_active")
        self.assertTrue(Path(wt["worktree_path"]).is_dir())

    def test_w5_reconcile_during_create_cannot_finalize_removed(self):
        from mao import worktrees as wt_mod

        real_run_git = wt_mod._run_git
        seen: dict[str, str] = {}

        def intercept(args, **kwargs):
            if args[:2] == ["worktree", "add"]:
                # Reproduced interleaving: after 'creating' commit, before real git worktree add.
                try:
                    wt_mod.reconcile_worktree(self.store, "wt-w5r")
                    seen["reconcile"] = "unexpected_success"
                except ConflictError as exc:
                    seen["reconcile"] = str(exc.details.get("reason"))
            return real_run_git(args, **kwargs)

        dest = self.wt_base / "wt-w5r"
        with mock.patch("mao.worktrees._run_git", side_effect=intercept):
            created = self.cli(
                "worktree", "create", "--id", "wt-w5r", "--repo", str(self.repo),
                "--path", str(dest), "--branch", "feat-w5r",
            )
        self.assertEqual(seen["reconcile"], "worktree_operation_in_progress")
        self.assertEqual(created["status"], "active")
        self.assertEqual(self.cli("worktree", "show", "wt-w5r")["status"], "active")
        self.assertTrue(dest.is_dir())
        self.assertIn(str(dest.resolve()), _git(self.repo, "worktree", "list", "--porcelain"))

    def test_f6_create_finalization_conflict_preserves_checkout_through_reconcile(self):
        from mao import worktrees as wt_mod

        dest = self.wt_base / "wt-f6"
        dirty = dest / "local.txt"
        real_run_git = wt_mod._run_git

        def intercept(args, **kwargs):
            result = real_run_git(args, **kwargs)
            if args[:2] == ["worktree", "add"] and result.returncode == 0:
                dirty.write_text("local edits\n", encoding="utf-8")
                with self.store._connect(write=True) as conn:
                    conn.execute("UPDATE worktrees SET status = 'reconcile_needed' WHERE worktree_id = 'wt-f6'")
            return result

        with mock.patch("mao.worktrees._run_git", side_effect=intercept):
            err = self.cli(
                "worktree", "create", "--id", "wt-f6", "--repo", str(self.repo),
                "--path", str(dest), "--branch", "feat-f6", code=1,
            )
        self.assertEqual(err["details"]["reason"], "worktree_finalize_conflict")
        self.assertEqual(err["details"]["observed_status"], "reconcile_needed")
        self.assertTrue(err["details"]["reconcile_required"])
        self.assertIn(str(dest.resolve()), _git(self.repo, "worktree", "list", "--porcelain"))
        self.assertEqual(dirty.read_text(encoding="utf-8"), "local edits\n")
        reconciled = self.cli("worktree", "reconcile", "wt-f6")
        self.assertEqual(reconciled["reconcile_action"], "restored_active")
        self.cli("worktree", "remove", "wt-f6", "--confirm", code=5)
        self.assertEqual(dirty.read_text(encoding="utf-8"), "local edits\n")

    def test_w3_copied_git_link_sharing_index_and_head_rejected(self):
        aa = self.cli(
            "worktree", "create", "--id", "wt-aa", "--repo", str(self.repo),
            "--path", str(self.wt_base / "aa"), "--branch", "feat-aa",
        )
        bb = self.cli(
            "worktree", "create", "--id", "wt-bb", "--repo", str(self.repo),
            "--path", str(self.wt_base / "bb"), "--branch", "feat-bb",
        )
        aa_path, bb_path = Path(aa["worktree_path"]), Path(bb["worktree_path"])
        (aa_path / ".git").write_bytes((bb_path / ".git").read_bytes())
        # Precondition (as reproduced): Git in aa now uses bb's admin dir, index, and HEAD.
        self.assertEqual(_git(aa_path, "rev-parse", "--abbrev-ref", "HEAD"), "feat-bb")

        t1, _ = self._new_task("w3-shared-a")
        t2, _ = self._new_task("w3-shared-b")
        err_claim = self.cli("worktree", "claim", "wt-aa", "--task", t1, code=7)
        self.assertEqual(err_claim["details"]["reason"], "worktree_identity_mismatch")
        err_rm = self.cli("worktree", "remove", "wt-aa", "--confirm", code=7)
        self.assertEqual(err_rm["details"]["reason"], "worktree_identity_mismatch")
        self.assertTrue(aa_path.is_dir())
        self.assertEqual(self.cli("worktree", "show", "wt-aa")["status"], "active")
        # The genuine owner of the admin dir is unaffected.
        ok = self.cli("worktree", "claim", "wt-bb", "--task", t2)
        self.assertEqual(ok["status"], "active")

    def test_w4_assume_unchanged_and_skip_worktree_edits_block_removal(self):
        for flag in ("--assume-unchanged", "--skip-worktree"):
            slug = "au" if flag == "--assume-unchanged" else "sw"
            wt = self.cli(
                "worktree", "create", "--id", f"wt-w4-{slug}", "--repo", str(self.repo),
                "--path", str(self.wt_base / f"wt-w4-{slug}"), "--branch", f"feat-w4-{slug}",
            )
            wt_path = Path(wt["worktree_path"])
            _git(wt_path, "update-index", flag, "README.txt")
            # Control: flagged but byte-identical file is not treated as a hidden change.
            self.assertEqual(_git(wt_path, "status", "--porcelain"), "")
            (wt_path / "README.txt").write_text("local-only edit\n", encoding="utf-8")
            self.assertEqual(_git(wt_path, "status", "--porcelain"), "")

            err = self.cli("worktree", "remove", f"wt-w4-{slug}", "--confirm", code=5)
            self.assertEqual(err["details"]["reason"], "dirty_worktree")
            self.assertGreaterEqual(err["details"]["hidden_index_count"], 1)
            self.assertEqual((wt_path / "README.txt").read_text(encoding="utf-8"), "local-only edit\n")
            self.assertEqual(self.cli("worktree", "show", f"wt-w4-{slug}")["status"], "active")

            # Restoring the original bytes (flag still set) makes removal verifiably safe again.
            (wt_path / "README.txt").write_text("base\n", encoding="utf-8")
            rm_ok = self.cli("worktree", "remove", f"wt-w4-{slug}", "--confirm")
            self.assertEqual(rm_ok["status"], "removed")

    def test_w4_failed_create_cleanup_preserves_index_hidden_edits(self):
        hook_path = self.repo / ".git" / "hooks" / "post-checkout"
        hook_path.parent.mkdir(parents=True, exist_ok=True)
        hook_path.write_text(
            "#!/bin/sh\n"
            "git update-index --assume-unchanged README.txt\n"
            "printf 'hook local edit\\n' > README.txt\n"
            "exit 1\n",
            encoding="utf-8",
        )
        os.chmod(hook_path, 0o755)
        dest = self.wt_base / "wt-w4-create"
        try:
            err = self.cli(
                "worktree", "create", "--id", "wt-w4-create", "--repo", str(self.repo),
                "--path", str(dest), "--branch", "feat-w4-create", code=1,
            )
        finally:
            hook_path.unlink()
        self.assertEqual(err["details"]["reason"], "git_worktree_add_partial")
        self.assertTrue(err["details"]["preserved_dirty"])
        self.assertEqual((dest / "README.txt").read_text(encoding="utf-8"), "hook local edit\n")
        self.assertEqual(self.cli("worktree", "show", "wt-w4-create")["status"], "reconcile_needed")

    @unittest.skipIf(sys.platform.startswith("win"), "requires working POSIX executable bits")
    def test_f3_index_hidden_mode_only_changes_block_remove(self):
        _git(self.repo, "config", "core.filemode", "true")
        for flag, slug in (("--assume-unchanged", "au"), ("--skip-worktree", "sw")):
            for executable in (False, True):
                with self.subTest(flag=flag, originally_executable=executable):
                    _git(self.repo, "update-index", "--chmod=+x" if executable else "--chmod=-x", "README.txt")
                    _git(self.repo, "commit", "--allow-empty", "-m", "set fixture mode")
                    worktree_id = f"wt-f3-{slug}-{executable}"
                    dest = self.wt_base / worktree_id
                    self.cli(
                        "worktree", "create", "--id", worktree_id, "--repo", str(self.repo),
                        "--path", str(dest), "--branch", f"feat-{worktree_id}",
                    )
                    _git(dest, "update-index", flag, "README.txt")
                    tracked = dest / "README.txt"
                    mode = stat.S_IMODE(tracked.stat().st_mode)
                    self.assertEqual(bool(mode & stat.S_IXUSR), executable)
                    tracked.chmod(mode ^ stat.S_IXUSR)
                    self.assertEqual(_git(dest, "status", "--porcelain"), "")
                    err = self.cli("worktree", "remove", worktree_id, "--confirm", code=5)
                    self.assertEqual(err["details"]["reason"], "dirty_worktree")
                    self.assertEqual(err["details"]["hidden_index_count"], 1)
                    self.assertEqual(tracked.read_text(encoding="utf-8"), "base\n")
                    if slug == "au":
                        tracked.chmod(mode)
                    else:
                        _git(self.repo, "config", "core.filemode", "false")
                    try:
                        self.assertEqual(self.cli("worktree", "remove", worktree_id, "--confirm")["status"],
                                         "removed")
                    finally:
                        _git(self.repo, "config", "core.filemode", "true")

    @unittest.skipIf(sys.platform.startswith("win"), "requires working POSIX executable bits")
    def test_f3_failed_create_preserves_index_hidden_mode_only_change(self):
        _git(self.repo, "config", "core.filemode", "true")
        hook = self.repo / ".git" / "hooks" / "post-checkout"
        hook.write_text("#!/bin/sh\ngit update-index --assume-unchanged README.txt\nchmod u+x README.txt\nexit 1\n",
                        encoding="utf-8")
        hook.chmod(0o755)
        dest = self.wt_base / "wt-f3-create"
        err = self.cli(
            "worktree", "create", "--id", "wt-f3-create", "--repo", str(self.repo),
            "--path", str(dest), "--branch", "feat-f3-create", code=1,
        )
        self.assertEqual(err["details"]["reason"], "git_worktree_add_partial")
        self.assertTrue(err["details"]["preserved_dirty"])
        self.assertTrue((dest / "README.txt").stat().st_mode & stat.S_IXUSR)
        self.assertEqual((dest / "README.txt").read_text(encoding="utf-8"), "base\n")

    def test_n4_instrumented_popen_factory_cannot_fail_after_supervisor_start(self):
        from mao.db import MaoStore as _Store
        from mao.worker import WorkerManager

        self.cli(
            "worktree", "create", "--id", "wt-n4", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-n4"), "--branch", "feat-n4",
        )
        t1, tdir = self._new_task("n4-wrapped")
        self._bind_checkout(t1, "wt-n4", self.wt_base / "wt-n4")
        marker = tdir / "n4-marker.txt"
        orig_popen = subprocess.Popen
        calls: list[list[str]] = []

        def forwarding_popen(cmd, *args, **kwargs):
            calls.append(list(cmd))
            return orig_popen(cmd, *args, **kwargs)

        wm = WorkerManager(_Store(self.state))
        with mock.patch("mao.worker.subprocess.Popen", side_effect=forwarding_popen):
            started = wm.start_worker(
                t1,
                adapter="generic",
                workspace_id="wt-n4",
                timeout_sec=30,
                command_template=[
                    sys.executable, "-c",
                    f"from pathlib import Path; Path({str(marker)!r}).write_text('ran')",
                ],
                wait=True,
            )
        self.assertTrue(calls, "instrumented factory must have been used")
        self.assertIsNotNone(started["worker"]["supervisor_pid"])
        self.assertNotEqual(started["worker"]["status"], "starting")
        self.assertEqual(marker.read_text(encoding="utf-8"), "ran")
        self.assertEqual(started["worker"]["status"], "exited")
        self.assertEqual(started["worker"]["exit_code"], 0)
        self.assertEqual(started["dispatch"]["workspace_id"], "wt-n4")
