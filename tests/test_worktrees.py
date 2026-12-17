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
from mao.worker import _SPAWNED_SUPERVISORS
from mao.worktrees import claim_worktree, retain_worktree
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
        d1 = self.store.create_dispatch(t1, dispatch_id="wt-c-01")["dispatch_id"]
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
        self.store.record_receipt(d1, "succeeded", "completed in worktree")
        verified = self.cli("contract", "verify", "c-wt", "--dispatch", d1)
        self.assertEqual(verified["verdict"], "verified")

        # Tree Drift inside worktree downgrades to unverified on recheck.
        (wt_path / "extra.txt").write_text("post-verify edit\n", encoding="utf-8")
        rechecked = self.cli("contract", "recheck", "c-wt")
        self.assertEqual(rechecked["verdict"], "unverified")
        self.assertIn("tree_drift", rechecked["reasons"])

    def test_worker_start_worktree_validation_and_lifecycle(self):
        wt = self.cli(
            "worktree", "create", "--id", "wt-wrk", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-wrk"), "--branch", "feat-wrk",
        )
        wt_path = wt["worktree_path"]
        t1, _ = self._new_task("wt-run-1")
        t2, _ = self._new_task("wt-run-2")

        # Remote host and conflicting --workdir rejected.
        err_rem = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic", "--host", "remote-host",
            "--worktree", "wt-wrk", "--dry-run", "--cmd", "true", code=2,
        )
        self.assertEqual(err_rem["details"]["reason"], "remote_not_supported")
        err_wd = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic", "--workdir", str(self.root),
            "--worktree", "wt-wrk", "--dry-run", "--cmd", "true", code=2,
        )
        self.assertEqual(err_wd["details"]["reason"], "workdir_conflict")

        # Dry-run previews worktree workdir with zero claim side effects.
        dry = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic",
            "--worktree", "wt-wrk", "--dry-run", "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass",
        )
        self.assertEqual(dry["launch_spec"]["workdir"], wt_path)
        self.assertIsNone(self.cli("worktree", "show", "wt-wrk")["active_claim"])

        # Real local generic worker running inside worktree writes receipt and exits 0.
        script = (
            "import json, os; from pathlib import Path; "
            f"assert Path.cwd().resolve() == Path({wt_path!r}).resolve(); "
            "Path(os.environ['MAO_RECEIPT_FILE']).write_text(json.dumps({"
            "'dispatch_id': os.environ['MAO_DISPATCH_ID'], "
            "'launch_token': os.environ['MAO_LAUNCH_TOKEN'], "
            "'outcome': 'succeeded', 'summary': 'ok', 'files_changed': [], 'remaining_work': ''"
            "}))"
        )
        started = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic",
            "--worktree", "wt-wrk", "--wait", "--timeout", "30",
            "--cmd", sys.executable, "--cmd=-c", "--cmd", script,
        )
        self.assertTrue(started["settled"])
        self.assertEqual(started["dispatch"]["status"], "completed")
        # Claim is retained after exit until coordinator runs `worker release` (or explicit `worktree release`).
        wt_after_exit = self.cli("worktree", "show", "wt-wrk")
        self.assertIsNotNone(wt_after_exit["active_claim"])
        self.assertEqual(wt_after_exit["active_claim"]["owner_dispatch_id"], started["dispatch"]["dispatch_id"])

        # Competing task cannot start on the same worktree before release (and leaves no orphan dispatch).
        err_busy = self.cli(
            "worker", "start", "--task", t2, "--agent", "generic",
            "--worktree", "wt-wrk", "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass", code=5,
        )
        self.assertEqual(err_busy["details"]["reason"], "worktree_already_claimed")
        self.assertEqual(self.store.list_dispatches(task_id=t2), [])

        # Releasing the confirmed-exited worker releases the worktree claim automatically.
        self.cli("worker", "release", started["worker"]["worker_id"])
        self.assertIsNone(self.cli("worktree", "show", "wt-wrk")["active_claim"])

    def test_w1_live_and_unverifiable_bound_writer_cannot_be_released(self):
        self.cli(
            "worktree", "create", "--id", "wt-w1", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w1"), "--branch", "feat-w1",
        )
        t1, _ = self._new_task("w1-live")
        started = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic",
            "--worktree", "wt-w1", "--timeout", "30",
            "--cmd", sys.executable, "--cmd=-c", "--cmd", "import time; time.sleep(30)",
        )
        worker_id = started["worker"]["worker_id"]
        disp_id = started["dispatch"]["dispatch_id"]
        sup_pid = started["worker"]["supervisor_pid"]
        try:
            st_live = self.cli("worker", "status", worker_id)
            self.assertEqual(st_live["liveness"], "live")

            # Matching-owner release MUST refuse while bound worker is live!
            err_match = self.cli(
                "worktree", "release", "wt-w1", "--task", t1, "--dispatch", disp_id, code=5
            )
            self.assertEqual(err_match["details"]["reason"], "bound_worker_live")

            # Mark-stale + --stale release MUST ALSO refuse while bound worker is live!
            self.cli("worktree", "mark-stale", "wt-w1", "--reason", "operator marked stale")
            err_stale = self.cli(
                "worktree", "release", "wt-w1", "--stale", "--reason", "attempted force release", code=5
            )
            self.assertEqual(err_stale["details"]["reason"], "bound_worker_live")
        finally:
            self.cli("worker", "stop", worker_id)
            self.cli("worker", "status", worker_id)

        self.assertNotIn(sup_pid, _SPAWNED_SUPERVISORS)

        # After confirmed stop/exit, stale release succeeds.
        rel_ok = self.cli("worktree", "release", "wt-w1", "--stale", "--reason", "confirmed exited")
        self.assertEqual(rel_ok["status"], "released")

        # Uncertain/unverifiable bound worker remains fenced even after mark-stale.
        t2, _ = self._new_task("w1-uncertain")
        d2 = self.store.create_dispatch(t2, dispatch_id="w1-unc-01")["dispatch_id"]
        self.store.register_worker(
            d2,
            adapter="generic",
            host="local",
            workdir=str(self.wt_base / "wt-w1"),
            command=[sys.executable, "-c", "pass"],
            log_file=str(self.root / "w1-unc.log"),
            status="exited",
            pid=None,
            pgid=None,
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

    def test_f2_worker_release_preserves_replacement_claims_on_same_and_other_worktrees(self):
        for target in ("same", "other"):
            with self.subTest(target=target):
                worktree_id = f"wt-f2-{target}"
                self.cli(
                    "worktree", "create", "--id", worktree_id, "--repo", str(self.repo),
                    "--path", str(self.wt_base / worktree_id), "--branch", f"feat-f2-{target}",
                )
                task_id, _ = self._new_task(f"f2-{target}")
                started = self.cli(
                    "worker", "start", "--task", task_id, "--agent", "generic",
                    "--worktree", worktree_id, "--wait", "--timeout", "30",
                    "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass",
                )
                owner_args = ("--task", task_id, "--dispatch", started["dispatch"]["dispatch_id"])
                old = self.cli("worktree", "release", worktree_id, *owner_args)
                replacement_id = worktree_id
                if target == "other":
                    replacement_id = "wt-f2-replacement"
                    self.cli(
                        "worktree", "create", "--id", replacement_id, "--repo", str(self.repo),
                        "--path", str(self.wt_base / replacement_id), "--branch", "feat-f2-replacement",
                    )
                replacement = self.cli("worktree", "claim", replacement_id, *owner_args)
                self.assertNotEqual(replacement["claim_id"], old["claim_id"])
                worker_id = started["worker"]["worker_id"]
                self.cli("worker", "release", worker_id)
                self.cli("worker", "release", worker_id)
                shown = self.cli("worktree", "show", replacement_id)
                self.assertIsNotNone(shown["active_claim"])
                self.assertEqual(shown["active_claim"]["claim_id"], replacement["claim_id"])
                err = self.cli("worktree", "release", replacement_id, "--stale",
                               "--reason", "worker exited", code=5)
                self.assertEqual(err["details"]["reason"], "claim_not_stale")
                self.cli("worktree", "remove", replacement_id, "--confirm", code=5)
                self.assertTrue(Path(shown["worktree_path"]).is_dir())

    def test_f2_draft_migration_leaves_unbound_claim_for_explicit_release(self):
        wt = self.cli(
            "worktree", "create", "--id", "wt-f2-draft", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-f2-draft"), "--branch", "feat-f2-draft",
        )
        task_id, _ = self._new_task("f2-draft")
        dispatch_id = self.store.create_dispatch(task_id)["dispatch_id"]
        worker = self.store.register_worker(
            dispatch_id, adapter="generic", host="local", workdir=wt["worktree_path"],
            command=[sys.executable, "-c", "pass"], log_file=str(self.root / "draft.log"),
            status="exited",
        )
        self.store.confirm_worker_exit(worker["worker_id"])
        owner_args = ("--task", task_id, "--dispatch", dispatch_id)
        claim = self.cli("worktree", "claim", "wt-f2-draft", *owner_args)
        self.rebuild_draft_table(self.store, "workers", "worktree_claim_id")
        self.store = MaoStore(self.state)

        self.cli("worker", "release", worker["worker_id"])
        shown = self.cli("worktree", "show", "wt-f2-draft")
        self.assertEqual(shown["active_claim"]["claim_id"], claim["claim_id"])
        self.assertEqual(self.cli("worktree", "release", "wt-f2-draft", *owner_args)["status"], "released")

    def test_f2_spawn_and_stale_settlement_only_update_the_launch_claim(self):
        from mao.worker import WorkerManager

        class AbortLaunch(Exception):
            pass

        for stale in (False, True):
            with self.subTest(stale=stale):
                bound = f"wt-f2-bound-{stale}"
                manual = f"wt-f2-manual-{stale}"
                for worktree_id in (bound, manual):
                    self.cli(
                        "worktree", "create", "--id", worktree_id, "--repo", str(self.repo),
                        "--path", str(self.wt_base / worktree_id), "--branch", f"feat-{worktree_id}",
                    )
                task_id, _ = self._new_task(f"f2-settle-{stale}")

                def settle_before_spawn(worker, dispatch, _spec):
                    claim_worktree(self.store, manual, task_id=task_id, dispatch_id=dispatch["dispatch_id"])
                    reasons = ({"mark_worktree_stale_reason": "startup_timeout"} if stale else
                               {"release_worktree_reason": "worker_spawn_failed"})
                    result = self.store.settle_worker_and_dispatch(
                        worker["worker_id"], "exited", dispatch_status="failed", **reasons,
                    )
                    self.assertTrue(result["claimed_worker"])
                    raise AbortLaunch()

                with self.assertRaises(AbortLaunch):
                    WorkerManager(self.store).start_worker(
                        task_id, adapter="generic", worktree_id=bound,
                        command_template=[sys.executable, "-c", "pass"],
                        on_worker_registered=settle_before_spawn,
                    )
                bound_state = self.cli("worktree", "show", bound)
                self.assertIsNone(bound_state["active_claim"])
                with self.store._connect() as conn:
                    self.assertEqual(conn.execute(
                        "SELECT status FROM worktree_claims WHERE worktree_id = ?", (bound,),
                    ).fetchone()[0], "stale" if stale else "released")
                self.assertIsNotNone(self.cli("worktree", "show", manual)["active_claim"])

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
        err_dry = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic",
            "--worktree", "wt-w3-sym", "--dry-run", "--cmd", "true", code=7,
        )
        self.assertEqual(err_dry["details"]["reason"], "symlink_escape")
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

    def test_w6_child_spawn_failure_releases_claim_atomically(self):
        self.cli(
            "worktree", "create", "--id", "wt-w6", "--repo", str(self.repo),
            "--path", str(self.wt_base / "wt-w6"), "--branch", "feat-w6",
        )
        t1, _ = self._new_task("w6-missing-bin")
        t2, _ = self._new_task("w6-next-writer")
        res = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic",
            "--worktree", "wt-w6", "--wait", "--timeout", "15",
            "--cmd", "/nonexistent/mao-missing-executable-xyz",
        )
        self.assertEqual(res["worker"]["status"], "exited")
        self.assertEqual(res["worker"]["termination_reason"], "spawn_failed")
        self.assertIsNotNone(res["worker"]["exit_confirmed_at"])
        wt_after = self.cli("worktree", "show", "wt-w6")
        self.assertIsNone(wt_after["active_claim"])
        self.assertIsNone(wt_after["stale_claim"])
        # Next writer can claim immediately without stale stranding.
        c2 = self.cli("worktree", "claim", "wt-w6", "--task", t2)
        self.assertEqual(c2["status"], "active")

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
        err_dry = self.cli(
            "worker", "start", "--task", t1, "--agent", "generic",
            "--worktree", "wt-aa", "--dry-run", "--cmd", "true", code=7,
        )
        self.assertEqual(err_dry["details"]["reason"], "worktree_identity_mismatch")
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
                worktree_id="wt-n4",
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
        self.assertEqual(started["worktree"]["worktree_id"], "wt-n4")


class SchemaV11MigrationTest(RoutingTest):
    def setUp(self):
        super().setUp()
        env = mock.patch.dict(os.environ, _clean_coordinator_env(), clear=True)
        env.start()
        self.addCleanup(env.stop)

        store = MaoStore(self.state)
        store.create_run("v10-legacy", run_id="run")
        task = store.create_task("run", "legacy", str(self.root / "TASK.md"))
        store.create_dispatch(task["task_id"], dispatch_id="existing")
        store.record_receipt("existing", "succeeded", "legacy receipt")
        store.create_pool("cheap", 2, per_wave_cap=4, scarcity="low", reserve_floor=0)
        store.reserve_pool("cheap", "plan-1")
        data = empty()
        add(data, "u1", BUILD, pool="cheap")
        data["site"]["quota_pools"]["cheap"].update(max_lanes=2, per_wave_cap=4, scarcity="low", reserve_floor=0)
        registry.import_site(store, data["site"])
        self.cli(
            "evidence", "record", "--dispatch", "existing", "--unit", "u1",
            "--task-family", "build", "--role", "author", "--dimension", BUILD,
            "--verdict", "verified", "--verdict-source", "independent_review",
        )

        self.copy = self.root / "v10-copy"
        self.copy.mkdir()
        self.db = self.copy / "state.db"
        with closing(sqlite3.connect(store.db_path)) as src, closing(sqlite3.connect(self.db)) as dst:
            src.backup(dst)
            dst.executescript(
                """
                DROP TABLE worktree_claims;
                DROP TABLE worktrees;
                DROP TABLE probe_drift_events;
                DROP TABLE probe_baselines;
                DROP TABLE probe_results;
                DROP TABLE probe_runs;
                DROP TABLE probe_suites;
                PRAGMA user_version = 10;
                """
            )
            self.v10_rows = {
                name: dst.execute(f"SELECT * FROM {name}").fetchall()
                for (name,) in dst.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }

    def test_v10_to_v11_preserves_rows_and_double_open_is_idempotent(self):
        for _ in range(2):
            upgraded = MaoStore(self.copy)
            with closing(sqlite3.connect(self.db)) as conn:
                self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
                self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
                for table, rows in self.v10_rows.items():
                    self.assertEqual(conn.execute(f"SELECT * FROM {table}").fetchall(), rows)
            self.assertTrue(MaoStore.inspect_upgrade_conflicts(self.copy)["already_current"])
            self.assertEqual(upgraded.get_pool("cheap")["active_units"], 1)

    def test_v11_incomplete_migration_rolls_back_and_recover_upgrade_succeeds(self):
        partial = tuple(sql for sql in _SCHEMA_STATEMENTS if "idx_worktree_claims_one_active" not in sql)
        with mock.patch("mao.db._SCHEMA_STATEMENTS", partial), self.assertRaises(MaoError):
            MaoStore(self.copy)
        info = MaoStore.inspect_upgrade_conflicts(self.copy)
        self.assertEqual(info["schema_version"], 10)
        self.assertEqual(
            info["missing_tables"],
            [
                "probe_baselines",
                "probe_drift_events",
                "probe_results",
                "probe_runs",
                "probe_suites",
                "worktree_claims",
                "worktrees",
            ],
        )

        # Foreign key violation fails closed before version stamp.
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("UPDATE pool_reservations SET pool_id = 'ghost'")
            conn.commit()
        self.state = self.copy
        dry = self.cli("db", "recover-upgrade", "--dry-run")
        self.assertFalse(dry["recoverable"])
        self.assertTrue(any("Foreign key violation" in reason for reason in dry["blocking_reasons"]))
        with self.assertRaises(MaoError):
            MaoStore(self.copy)
        with closing(sqlite3.connect(self.db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 10)
            conn.execute("UPDATE pool_reservations SET pool_id = 'cheap'")
            conn.commit()

        recovered = self.cli("db", "recover-upgrade")
        self.assertEqual(recovered["schema_version"], SCHEMA_VERSION)
        with closing(sqlite3.connect(self.db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            for table, rows in self.v10_rows.items():
                self.assertEqual(conn.execute(f"SELECT * FROM {table}").fetchall(), rows)

    def test_m1_malformed_safety_index_rejected_on_both_upgrade_paths(self):
        for idx_name in ("idx_worktree_claims_one_active", "idx_worktrees_active_path"):
            with self.subTest(index=idx_name):
                bad_dir = self.root / f"m1-{idx_name}"
                bad_dir.mkdir()
                bad_db = bad_dir / "state.db"
                with closing(sqlite3.connect(self.db)) as src, closing(sqlite3.connect(bad_db)) as dst:
                    src.backup(dst)
                    dst.execute(f"CREATE INDEX {idx_name} ON runs(run_id)")
                    dst.commit()

                info = MaoStore.inspect_upgrade_conflicts(bad_dir)
                self.assertFalse(info["already_current"])
                self.assertFalse(info["schema_complete"])
                self.assertIn(idx_name, info["invalid_indexes"])

                # Both MaoStore open and recover_upgrade must reject malformed safety index before stamping v11.
                with self.assertRaises(MaoError):
                    MaoStore(bad_dir)
                with closing(sqlite3.connect(bad_db)) as conn:
                    self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 10)

                with self.assertRaises(MaoError):
                    MaoStore.recover_upgrade(bad_dir)
                with closing(sqlite3.connect(bad_db)) as conn:
                    self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 10)

    def test_m2_v10_worker_request_receipt_replays_and_changed_worktree_rejected(self):
        upgraded = MaoStore(self.copy)
        self.state = self.copy
        tdir = self.root / "m2-task"
        tdir.mkdir(parents=True, exist_ok=True)
        brief = tdir / "TASK.md"
        brief.write_text("# m2 brief\n", encoding="utf-8")
        task = upgraded.create_task("run", "m2-replay", str(brief), task_dir=str(tdir))
        task_id = task["task_id"]

        # Seed a completed v10 worker.start mutation_receipt (NO worktree_id key in payload!).
        v10_payload = {
            "task_id": task_id,
            "adapter": "generic",
            "host": "local",
            "workdir": None,
            "model": None,
            "effort": None,
            "permission_mode": None,
            "allowed_tools": None,
            "disallowed_tools": None,
            "allow_interactive_tools": False,
            "dangerously_skip_permissions": False,
            "timeout_sec": DEFAULT_TIMEOUT_SEC,
            "stall_timeout_sec": DEFAULT_STALL_TIMEOUT_SEC,
            "log_file": None,
            "result_file": None,
            "retry_of": None,
            "change_summary": "",
            "dispatch_id": None,
            "binary": None,
            "command_template": [sys.executable, "-c", "pass"],
            "env_path": None,
            "prompt_prefix": None,
            "override_prior_worker": False,
        }
        v10_hash = MaoStore._hash_mutation_payload(v10_payload)
        cached_resp = {"dispatch": {"dispatch_id": "v10-disp-01"}, "worker": {"worker_id": "v10-wrk-01"}}
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute(
                "INSERT INTO mutation_receipts (request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, 'worker.start', ?, 'completed', ?, '2026-12-15T00:00:00Z', '2026-12-15T00:00:00Z')",
                ("req-v10-nowt", v10_hash, json.dumps(cached_resp)),
            )
            conn.commit()

        # Replaying the exact v10 no-worktree start succeeds!
        replayed = self.cli(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--request-id", "req-v10-nowt", "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass",
        )
        self.assertTrue(replayed["replayed"])
        self.assertEqual(replayed["worker"]["worker_id"], "v10-wrk-01")

        # Replaying the same v10 request_id WITH a worktree_id fails with request_mismatch!
        err_add_wt = self.cli(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--request-id", "req-v10-nowt", "--worktree", "wt-changed",
            "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass", code=5,
        )
        self.assertEqual(err_add_wt["details"]["reason"], "request_mismatch")

        # Draft v11 hashed the explicit null key. Its completed start also replays.
        draft_dir = self.root / "m2-draft-v11"
        draft_db = self._build_prerelease_v11_draft_state(draft_dir)
        with closing(sqlite3.connect(draft_db)) as conn:
            conn.execute(
                "INSERT INTO mutation_receipts (request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, 'worker.start', ?, 'completed', ?, '2026-12-15T00:00:00Z', '2026-12-15T00:00:00Z')",
                ("req-draft-nowt", MaoStore._hash_mutation_payload(dict(v10_payload, worktree_id=None)),
                 json.dumps(cached_resp)),
            )
            conn.commit()
        MaoStore.recover_upgrade(draft_dir)
        self.state = draft_dir
        args = ("worker", "start", "--task", task_id, "--agent", "generic",
                "--request-id", "req-draft-nowt", "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass")
        replayed = self.cli(*args)
        self.assertTrue(replayed["replayed"])
        self.assertEqual(replayed["worker"]["worker_id"], "v10-wrk-01")
        self.assertEqual(self.cli(*args, "--worktree", "wt-changed", code=5)["details"]["reason"], "request_mismatch")
        self.state = self.copy

        # Worktree-bound request_id replays with same worktree_id and rejects a different worktree_id!
        v11_payload = dict(v10_payload, worktree_id="wt-one")
        v11_hash = MaoStore._hash_mutation_payload(v11_payload)
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute(
                "INSERT INTO mutation_receipts (request_id, method, payload_hash, state, response_json, created_at, updated_at) "
                "VALUES (?, 'worker.start', ?, 'completed', ?, '2026-12-15T00:00:00Z', '2026-12-15T00:00:00Z')",
                ("req-v11-wt", v11_hash, json.dumps(cached_resp)),
            )
            conn.commit()
        rep_wt = self.cli(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--request-id", "req-v11-wt", "--worktree", "wt-one",
            "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass",
        )
        self.assertTrue(rep_wt["replayed"])
        err_diff_wt = self.cli(
            "worker", "start", "--task", task_id, "--agent", "generic",
            "--request-id", "req-v11-wt", "--worktree", "wt-two",
            "--cmd", sys.executable, "--cmd=-c", "--cmd", "pass", code=5,
        )
        self.assertEqual(err_diff_wt["details"]["reason"], "request_mismatch")

    def test_n2_v10_probe_labels_keep_manual_evidence_and_stats(self):
        # Both labels were allowed on manual evidence in schema v10.
        with closing(sqlite3.connect(self.db)) as conn:
            ddl = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'dispatch_evidence'"
            ).fetchone()[0]
            columns = ", ".join(row[1] for row in conn.execute("PRAGMA table_info(dispatch_evidence)")
                                if row[1] != "legacy_probe_label")
            conn.execute("ALTER TABLE dispatch_evidence RENAME TO evidence_with_marker")
            conn.execute("\n".join(line for line in ddl.splitlines() if "legacy_probe_label" not in line))
            conn.execute(
                f"INSERT INTO dispatch_evidence ({columns}) SELECT {columns} FROM evidence_with_marker"
            )
            conn.execute("DROP TABLE evidence_with_marker")
            conn.execute("UPDATE dispatch_evidence SET mode = 'probe', task_family = 'legacy_mode'")
            conn.execute(
                "INSERT INTO dispatches (dispatch_id, task_id, run_id, attempt, task_dir, brief_path, status, created_at) "
                "SELECT 'existing-version', task_id, run_id, 1, task_dir, brief_path, status, created_at "
                "FROM dispatches WHERE dispatch_id = 'existing'"
            )
            conn.execute(
                "INSERT INTO dispatch_evidence "
                "(dispatch_id, unit_id, effort, task_family, role, dimension, mode, acceptance_version, "
                "verdict, verdict_source, verdict_at, notes, created_at) "
                "SELECT 'existing-version', unit_id, effort, 'legacy_version', role, dimension, 'normal', "
                "'probe-v1', verdict, verdict_source, verdict_at, notes, created_at "
                "FROM dispatch_evidence WHERE dispatch_id = 'existing'"
            )
            conn.commit()
        self.state = self.copy
        for family in ("legacy_mode", "legacy_version", None):
            with self.subTest(family=family):
                args = ("--task-family", family) if family else ()
                quality = self.cli("evidence", "stats", *args)["quality"]
                self.assertEqual({r["task_family"]: (r["n"], r["s"]) for r in quality},
                                 {f: (1, 1) for f in ((family,) if family else ("legacy_mode", "legacy_version"))})
        with MaoStore(self.copy)._connect() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM probe_results").fetchone()[0], 0)
            self.assertEqual([tuple(row) for row in conn.execute(
                "SELECT mode, acceptance_version FROM dispatch_evidence ORDER BY attribution_id"
            )], [("probe", None), ("normal", "probe-v1")])

    def test_f5_stamped_draft_orphan_does_not_become_manual_evidence(self):
        store = MaoStore(self.copy)
        self.rebuild_draft_table(store, "dispatch_evidence", "legacy_probe_label")
        with closing(sqlite3.connect(self.db)) as conn:
            conn.execute("UPDATE dispatch_evidence SET mode = 'probe'")
            conn.commit()
        self.state = self.copy
        stats = self.cli("evidence", "stats", code=5)
        self.assertEqual(stats["details"]["reason"], "orphan_probe_attribution")
        with store._connect(write=True) as conn:
            conn.execute("UPDATE dispatch_evidence SET verdict = NULL, verdict_source = NULL, verdict_at = NULL")
        err = self.cli(
            "evidence", "verdict", "--dispatch", "existing", "--dimension", "coupled_implementation",
            "--verdict", "verified", "--verdict-source", "independent_review", code=5,
        )
        self.assertEqual(err["details"]["reason"], "orphan_probe_attribution")

    def test_f4_dry_run_blocks_duplicate_dispatch_when_index_is_missing(self):
        self.state = self.root / "draft-f4"
        db = self._build_prerelease_v11_draft_state(self.state, duplicate_probe_dispatch=True)
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("DROP INDEX idx_probe_results_dispatch")
            conn.commit()
        dry = self.cli("db", "recover-upgrade", "--dry-run")
        self.assertFalse(dry["recoverable"])
        self.assertIn("idx_probe_results_dispatch", dry["missing_indexes"])
        self.assertTrue(any("duplicate dispatch_id" in reason for reason in dry["blocking_reasons"]))
        with self.assertRaises(ConflictError):
            MaoStore.recover_upgrade(self.state)
        with closing(sqlite3.connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM probe_results").fetchone()[0], 4)

    def test_n3_dry_run_blocks_unsupported_index_definitions(self):
        valid_draft = self.root / "n3-supported"
        self._build_prerelease_v11_draft_state(valid_draft)
        self.assertTrue(MaoStore.recover_upgrade(valid_draft, dry_run=True)["recoverable"])
        definitions = (
            "ON worktree_claims(worktree_id) WHERE status = 'ACTIVE'",
            "ON worktree_claims(owner_key) WHERE status = 'active'",
            "ON worktree_claims(worktree_id)",
            "ON worktree_claims(worktree_id, owner_key) WHERE status = 'active'",
        )
        for index, definition in enumerate(definitions):
            with self.subTest(definition=definition):
                bad_dir = self.root / f"n3-invalid-{index}"
                db = self._build_prerelease_v11_draft_state(bad_dir)
                name = "idx_worktree_claims_one_active"
                with closing(sqlite3.connect(db)) as conn:
                    conn.execute(f"DROP INDEX {name}")
                    conn.execute(f"CREATE UNIQUE INDEX {name} {definition}")
                    conn.commit()
                dry = MaoStore.recover_upgrade(bad_dir, dry_run=True)
                self.assertIn(name, dry["invalid_indexes"])
                self.assertFalse(dry["recoverable"])
                self.assertTrue(any(name in reason for reason in dry["blocking_reasons"]))
                with self.assertRaises(MaoError):
                    MaoStore.recover_upgrade(bad_dir)

    def _build_prerelease_v11_draft_state(
        self, target_dir: Path, *, duplicate_probe_dispatch: bool = False
    ) -> Path:
        """Create a stamped-v11 pre-fix Batch 5 draft DB with missing probe_baselines cols, non-unique dispatch index, and draft worktrees CHECK."""
        target_dir.mkdir(parents=True, exist_ok=True)
        seed_store = MaoStore(target_dir)
        seed_store.create_run("draft-v11", run_id="run-draft")
        t1 = seed_store.create_task("run-draft", "p1", str(self.root / "P1.md"))["task_id"]
        t2 = seed_store.create_task("run-draft", "p2", str(self.root / "P2.md"))["task_id"]
        t3 = seed_store.create_task("run-draft", "p3", str(self.root / "P3.md"))["task_id"]
        seed_store.create_dispatch(t1, dispatch_id="d-ok-1")
        seed_store.create_dispatch(t2, dispatch_id="d-st-1")
        seed_store.create_dispatch(t3, dispatch_id="d-st-2")
        db_path = target_dir / "state.db"
        sha64 = "a" * 64
        with closing(sqlite3.connect(db_path)) as conn:
            conn.executescript(
                """
                PRAGMA foreign_keys = OFF;
                DROP INDEX idx_probe_results_dispatch;
                CREATE INDEX idx_probe_results_dispatch ON probe_results(dispatch_id);

                DROP TABLE probe_baselines;
                CREATE TABLE probe_baselines (
                    unit_id TEXT NOT NULL,
                    effort TEXT NOT NULL DEFAULT 'default',
                    dimension TEXT NOT NULL CHECK(dimension IN ('coupled_implementation','mechanical_execution','adversarial_review','adjudication','verifiable_research','long_context_multimodal','defect_recall','clean_pass')),
                    suite_version TEXT NOT NULL REFERENCES probe_suites(suite_version),
                    suite_sha256 TEXT NOT NULL CHECK(length(suite_sha256) = 64),
                    baseline_run_id TEXT NOT NULL,
                    baseline_n INTEGER NOT NULL CHECK(baseline_n >= 0),
                    baseline_s INTEGER NOT NULL CHECK(baseline_s >= 0 AND baseline_s <= baseline_n),
                    baseline_pass_rate REAL NOT NULL,
                    baseline_beta_l REAL NOT NULL,
                    baseline_established_at TEXT NOT NULL,
                    latest_run_id TEXT NOT NULL,
                    latest_n INTEGER NOT NULL CHECK(latest_n >= 0),
                    latest_s INTEGER NOT NULL CHECK(latest_s >= 0 AND latest_s <= latest_n),
                    latest_pass_rate REAL NOT NULL,
                    latest_beta_l REAL NOT NULL,
                    latest_evaluated_at TEXT NOT NULL,
                    stale INTEGER NOT NULL DEFAULT 0 CHECK(stale IN (0, 1)),
                    stale_reason TEXT,
                    stale_since TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (unit_id, effort, dimension, suite_version)
                );

                DROP TABLE worktrees;
                CREATE TABLE worktrees (
                    worktree_id TEXT PRIMARY KEY,
                    repo_root TEXT NOT NULL,
                    git_common_dir TEXT NOT NULL,
                    worktree_path TEXT NOT NULL,
                    branch TEXT NOT NULL,
                    base_ref TEXT NOT NULL,
                    base_commit TEXT NOT NULL,
                    host TEXT NOT NULL DEFAULT 'local' CHECK(host = 'local'),
                    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','stale','removed')),
                    retained INTEGER NOT NULL DEFAULT 0 CHECK(retained IN (0, 1)),
                    retain_reason TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    removed_at TEXT
                );
                CREATE UNIQUE INDEX idx_worktrees_active_path ON worktrees(worktree_path) WHERE status != 'removed';
                """
            )
            conn.execute(
                "INSERT INTO probe_suites (suite_version, suite_sha256, content_json, sealed_at) "
                "VALUES ('v1', ?, '{}', '2026-12-15T00:00:00Z')",
                (sha64,),
            )
            conn.execute(
                "INSERT INTO probe_results "
                "(probe_result_id, probe_run_id, dispatch_id, attribution_id, unit_id, effort, "
                "suite_version, suite_sha256, case_id, dimension, task_family, role, verdict, "
                "quality_outcome, exclusion_reason, is_duplicate_case, evaluated_at, created_at) "
                "VALUES "
                "(10, 'prun-ok-1', 'd-ok-1', NULL, 'u1', 'default', 'v1', ?, 'c-ok-1', 'mechanical_execution', 'probe_exec', 'executor', 'verified', 'verified', NULL, 0, '2026-12-15T00:00:00Z', '2026-12-15T00:00:00Z'), "
                "(20, 'prun-st-1', 'd-st-1', NULL, 'u1', 'default', 'v1', ?, 'c-st-1', 'defect_recall', 'probe_rev', 'lead_reviewer', 'verified', 'verified', NULL, 0, '2026-12-15T00:01:00Z', '2026-12-15T00:01:00Z'), "
                "(25, 'prun-st-2', 'd-st-2', NULL, 'u1', 'default', 'v1', ?, 'c-st-1', 'defect_recall', 'probe_rev', 'lead_reviewer', 'refuted', 'refuted', NULL, 0, '2026-12-15T00:02:00Z', '2026-12-15T00:02:00Z')",
                (sha64, sha64, sha64),
            )
            if duplicate_probe_dispatch:
                conn.execute(
                    "INSERT INTO probe_results "
                    "(probe_result_id, probe_run_id, dispatch_id, attribution_id, unit_id, effort, "
                    "suite_version, suite_sha256, case_id, dimension, task_family, role, verdict, "
                    "quality_outcome, exclusion_reason, is_duplicate_case, evaluated_at, created_at) "
                    "VALUES (26, 'prun-st-2', 'd-st-2', NULL, 'u1', 'default', 'v1', ?, 'c-st-2', 'defect_recall', 'probe_rev', 'lead_reviewer', 'refuted', 'refuted', NULL, 0, '2026-12-15T00:02:00Z', '2026-12-15T00:02:00Z')",
                    (sha64,),
                )
            conn.execute(
                "INSERT INTO probe_drift_events "
                "(unit_id, effort, dimension, suite_version, event_type, probe_run_id, actor, reason, details_json, created_at) "
                "VALUES "
                "('u1', 'default', 'mechanical_execution', 'v1', 'baseline_established', 'prun-ok-1', 'coordinator', 'init', '{}', '2026-12-15T00:00:00Z'), "
                "('u1', 'default', 'defect_recall', 'v1', 'baseline_established', 'prun-st-1', 'coordinator', 'init', '{}', '2026-12-15T00:01:00Z'), "
                "('u1', 'default', 'defect_recall', 'v1', 'drift_frozen', 'prun-st-2', 'coordinator', 'drop', '{}', '2026-12-15T00:02:00Z')"
            )
            conn.execute(
                "INSERT INTO probe_baselines "
                "(unit_id, effort, dimension, suite_version, suite_sha256, "
                "baseline_run_id, baseline_n, baseline_s, baseline_pass_rate, baseline_beta_l, baseline_established_at, "
                "latest_run_id, latest_n, latest_s, latest_pass_rate, latest_beta_l, latest_evaluated_at, "
                "stale, stale_reason, stale_since, updated_at) "
                "VALUES "
                "('u1', 'default', 'mechanical_execution', 'v1', ?, 'prun-ok-1', 3, 3, 1.0, 0.5, '2026-12-15T00:00:00Z', 'prun-ok-1', 3, 3, 1.0, 0.5, '2026-12-15T00:00:00Z', 0, NULL, NULL, '2026-12-15T00:00:00Z'), "
                "('u1', 'default', 'defect_recall', 'v1', ?, 'prun-st-1', 3, 3, 1.0, 0.5, '2026-12-15T00:01:00Z', 'prun-st-2', 3, 1, 0.333, 0.1, '2026-12-15T00:02:00Z', 1, 'pass_rate_drop', '2026-12-15T00:02:00Z', '2026-12-15T00:02:00Z')",
                (sha64, sha64),
            )
            conn.execute(
                "INSERT INTO worktrees "
                "(worktree_id, repo_root, git_common_dir, worktree_path, branch, base_ref, base_commit, "
                "host, status, retained, retain_reason, created_at, updated_at, removed_at) "
                "VALUES ('wt-draft', '/tmp/repo', '/tmp/repo/.git', '/tmp/wt-draft', 'feat-draft', 'main', "
                "'0123456789abcdef', 'local', 'active', 0, '', '2026-12-15T00:00:00Z', '2026-12-15T00:00:00Z', NULL)"
            )
            conn.execute(
                "INSERT INTO worktree_claims "
                "(worktree_id, owner_task_id, owner_dispatch_id, owner_principal_id, owner_key, status, "
                "claimed_at, released_at, release_reason) "
                "VALUES ('wt-draft', NULL, 'd-ok-1', NULL, 'dispatch:d-ok-1', 'released', "
                "'2026-12-15T00:00:00Z', '2026-12-15T00:01:00Z', 'done')"
            )
            conn.execute("PRAGMA user_version = 11")
            conn.commit()
        return db_path

    def test_prerelease_v11_draft_db_repairs_safely_without_data_loss(self):
        # 1. Direct MaoStore open safely repairs stamped-v11 draft DB with accurate backfill and zero data loss.
        open_dir = self.root / "draft-v11-open"
        open_db = self._build_prerelease_v11_draft_state(open_dir)

        info = MaoStore.inspect_upgrade_conflicts(open_dir)
        self.assertEqual(info["schema_version"], 11)
        self.assertEqual(info["target_schema_version"], SCHEMA_VERSION)
        self.assertFalse(info["already_current"])
        self.assertFalse(info["schema_complete"])
        self.assertTrue(info["needs_upgrade"])
        self.assertTrue(info["recoverable"])
        self.assertEqual(
            info["missing_columns"]["probe_baselines"],
            ["anchor_result_id", "eval_seq", "evaluated_runs_json", "stale_anchor_result_id"],
        )
        self.assertEqual(
            info["invalid_indexes"]["idx_probe_results_dispatch"],
            ["unique:False!=True"],
        )
        self.assertIn("worktrees", info["missing_constraints"])

        # Read-only open must still refuse to mutate an incomplete stamped-v11 DB.
        with self.assertRaises(MaoError) as ro_ctx:
            MaoStore.open_readonly(open_dir)
        self.assertEqual(ro_ctx.exception.details.get("reason"), "upgrade_required")

        # Opening via MaoStore repairs schema in-place and is idempotent on re-open.
        for _ in range(2):
            MaoStore(open_dir)
            self.assertTrue(MaoStore.inspect_upgrade_conflicts(open_dir)["already_current"])

        with closing(sqlite3.connect(open_db)) as conn:
            conn.row_factory = sqlite3.Row
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            idx_list = conn.execute('PRAGMA index_list("probe_results")').fetchall()
            disp_idx = next(r for r in idx_list if r["name"] == "idx_probe_results_dispatch")
            self.assertEqual(int(disp_idx["unique"]), 1)

            # Verify all rows preserved and probe_baselines backfilled accurately.
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM probe_results").fetchone()[0], 3)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM probe_drift_events").fetchone()[0], 3)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM worktree_claims").fetchone()[0], 1)

            pb_ok = conn.execute(
                "SELECT * FROM probe_baselines WHERE dimension = 'mechanical_execution'"
            ).fetchone()
            self.assertEqual(pb_ok["baseline_run_id"], "prun-ok-1")
            self.assertEqual(int(pb_ok["eval_seq"]), 1)
            self.assertEqual(int(pb_ok["anchor_result_id"]), 10)
            self.assertIsNone(pb_ok["stale_anchor_result_id"])
            self.assertEqual(json.loads(pb_ok["evaluated_runs_json"]), ["prun-ok-1"])

            pb_stale = conn.execute(
                "SELECT * FROM probe_baselines WHERE dimension = 'defect_recall'"
            ).fetchone()
            self.assertEqual(pb_stale["baseline_run_id"], "prun-st-1")
            self.assertEqual(pb_stale["latest_run_id"], "prun-st-2")
            self.assertEqual(int(pb_stale["stale"]), 1)
            self.assertEqual(int(pb_stale["eval_seq"]), 2)
            self.assertEqual(int(pb_stale["anchor_result_id"]), 25)
            self.assertEqual(int(pb_stale["stale_anchor_result_id"]), 25)
            self.assertEqual(json.loads(pb_stale["evaluated_runs_json"]), ["prun-st-1", "prun-st-2"])

            # Verify upgraded worktrees CHECK constraint accepts new lifecycle states while preserving existing row.
            conn.execute("UPDATE worktrees SET status = 'removing' WHERE worktree_id = 'wt-draft'")
            conn.execute("UPDATE worktrees SET status = 'active' WHERE worktree_id = 'wt-draft'")
            conn.commit()

        # 2. Explicit `mao db recover-upgrade` also repairs stamped-v11 draft DB cleanly and idempotently.
        rec_dir = self.root / "draft-v11-recover"
        self._build_prerelease_v11_draft_state(rec_dir)
        saved_state = self.state
        self.state = rec_dir
        try:
            dry = self.cli("db", "recover-upgrade", "--dry-run")
            self.assertFalse(dry["schema_complete"])
            self.assertTrue(dry["recoverable"])
            self.assertEqual(
                dry["invalid_indexes"]["idx_probe_results_dispatch"],
                ["unique:False!=True"],
            )
            rec = self.cli("db", "recover-upgrade")
            self.assertTrue(rec["upgraded"])
            self.assertFalse(rec["already_current"])
            self.assertEqual(rec["schema_version"], SCHEMA_VERSION)
            rec2 = self.cli("db", "recover-upgrade")
            self.assertTrue(rec2["already_current"])
            self.assertFalse(rec2["upgraded"])
        finally:
            self.state = saved_state
        MaoStore.open_readonly(rec_dir)

        # 3. Fail-closed when duplicate probe_results.dispatch_id rows exist (no silent deletion / data loss).
        dup_dir = self.root / "draft-v11-dup"
        dup_db = self._build_prerelease_v11_draft_state(dup_dir, duplicate_probe_dispatch=True)
        dup_info = MaoStore.inspect_upgrade_conflicts(dup_dir)
        self.assertFalse(dup_info["recoverable"])
        with self.assertRaises(ConflictError):
            MaoStore(dup_dir)
        with self.assertRaises(ConflictError):
            MaoStore.recover_upgrade(dup_dir)
        with closing(sqlite3.connect(dup_db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM probe_results").fetchone()[0], 4)

        # 4. Fail-closed when idx_probe_results_dispatch is on a wrong table (M1 preserved).
        bad_idx_dir = self.root / "draft-v11-bad-idx"
        bad_idx_db = self._build_prerelease_v11_draft_state(bad_idx_dir)
        with closing(sqlite3.connect(bad_idx_db)) as conn:
            conn.execute("DROP INDEX idx_probe_results_dispatch")
            conn.execute("CREATE INDEX idx_probe_results_dispatch ON runs(run_id)")
            conn.commit()
        with self.assertRaises(MaoError):
            MaoStore(bad_idx_dir)
        with self.assertRaises(MaoError):
            MaoStore.recover_upgrade(bad_idx_dir)
