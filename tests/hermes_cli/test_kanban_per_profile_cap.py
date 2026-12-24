"""Regression tests for #21582 — per-profile concurrency cap in dispatcher.

When ``kanban.max_in_progress_per_profile`` is set, no single profile
gets more than N workers running at once even if the global
``max_in_progress`` cap would allow it. Prevents one profile's local
model / API quota / browser pool from being overwhelmed by a fan-out.
"""
from __future__ import annotations

import multiprocessing
import os
import sqlite3
from pathlib import Path
from contextlib import closing

import pytest


@pytest.fixture
def fake_executor_dispatch(monkeypatch):
    """Test the accounting of an explicitly supplied callback, not an execution grant."""
    monkeypatch.setattr("hermes_cli.kanban_worker_preflight.require_guarded_executor", lambda: None)


@pytest.fixture()
def isolated_kanban_home_with_profiles(tmp_path, monkeypatch):
    """Fresh shared root; no native scopes or worker payloads."""
    test_home = tmp_path / ".hermes"
    for prof in ("alpha", "beta", "default"):
        profile = test_home / "profiles" / prof
        profile.mkdir(parents=True)
        (profile / "config.yaml").write_text("{}\n")
    monkeypatch.setenv("HERMES_HOME", str(test_home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(test_home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    from hermes_cli import kanban_db
    from hermes_cli import kanban_db_dispatch
    monkeypatch.setattr(kanban_db_dispatch, "_system_memory_sample", dict)
    monkeypatch.setattr(kanban_db_dispatch, "reconcile_orphan_worker_scopes", lambda *a, **k: [])
    return kanban_db


def _fake_spawn(*args, **kwargs):
    return 12345


def test_executor_hold_never_claims_or_uses_an_alternate_launcher(isolated_kanban_home_with_profiles):
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc, kanban_db_dispatch as dispatch

    with kbc.connect_closing() as conn:
        task_id = kb.create_task(conn, title="No executor proof", assignee="alpha")
        for launcher in (None, _fake_spawn):
            result = dispatch.dispatch_once(conn, spawn_fn=launcher)
            assert result.respawn_guarded == [(task_id, "kanban_executor_grant_unavailable")]
            assert not result.spawned
        task = kb.get_task(conn, task_id)
        assert task.status == "ready" and task.claim_lock is None
        assert not conn.execute("SELECT 1 FROM task_runs WHERE task_id=?", (task_id,)).fetchone()




def test_cap_2_balances_two_profiles(isolated_kanban_home_with_profiles):
    """With cap=2: 2 alpha + 2 beta dispatched; remaining 3 alpha + 1 beta
    deferred to skipped_per_profile_capped."""
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd
    with kbc.connect_closing() as conn:
        kb.create_board(slug="default", name="Test")
        for i in range(5):
            kb.create_task(conn, title=f"a{i}", assignee="alpha")
        for i in range(3):
            kb.create_task(conn, title=f"b{i}", assignee="beta")
    with kbc.connect_closing() as conn:
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn, dry_run=True,
            max_in_progress_per_profile=2,
        )
    spawn_assignees = [s[1] for s in res.spawned]
    capped_assignees = [c[1] for c in res.skipped_per_profile_capped]
    assert spawn_assignees.count("alpha") == 2
    assert spawn_assignees.count("beta") == 2
    assert capped_assignees.count("alpha") == 3
    assert capped_assignees.count("beta") == 1




def test_capped_tasks_dispatched_on_subsequent_tick(fake_executor_dispatch, isolated_kanban_home_with_profiles):
    """A task deferred this tick because its profile was at cap should be
    eligible for dispatch on the next tick (after running tasks complete).
    This verifies the cap is per-tick state, not a permanent block."""
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd
    with kbc.connect_closing() as conn:
        kb.create_board(slug="default", name="Test")
        [kb.create_task(conn, title=f"a{i}", assignee="alpha") for i in range(3)]

    # First tick: cap=1, only 1 alpha dispatched
    with kbc.connect_closing() as conn:
        res1 = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn, dry_run=False,
            max_in_progress_per_profile=1,
        )
    assert len(res1.spawned) == 1
    assert len(res1.skipped_per_profile_capped) == 2

    # Simulate the running task completing — set it back to done so the
    # 'running' count drops
    spawned_id = res1.spawned[0][0]
    with kbc.connect_closing() as conn:
        with kb.write_txn(conn):
            conn.execute(
                "UPDATE tasks SET status = 'done', claim_lock = NULL WHERE id = ?",
                (spawned_id,),
            )

    # Second tick: 1 more alpha should now dispatch
    with kbc.connect_closing() as conn:
        res2 = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn, dry_run=False,
            max_in_progress_per_profile=1,
        )
    assert len(res2.spawned) == 1
    assert len(res2.skipped_per_profile_capped) == 1
    assert res2.spawned[0][0] != spawned_id  # different task this time



@pytest.mark.platforms("posix")
@pytest.mark.parametrize("failure", [
    None, "lock_missing", "lock_denied", "inventory_denied", "database_unreadable",
    "database_missing", "dangling_alias", "hardlink_alias",
])
def test_shared_root_profile_admission_and_release(
    fake_executor_dispatch,
    isolated_kanban_home_with_profiles, monkeypatch, failure,
):
    """Pins/aliases cannot hide or multiply another live board's worker."""
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd
    from hermes_cli import sqlite_safe_read

    kb.create_board("board-a")
    kb.create_board("board-b")
    with kbc.connect_closing(board="board-a") as first:
        running = kb.create_task(first, title="running alpha", assignee="alpha")
        assert kb.claim_task(first, running) is not None
    first_path = kb.kanban_db_path(board="board-a")
    alias_dir = kb.boards_root() / "alias"
    alias_dir.mkdir()
    (alias_dir / "kanban.db").symlink_to(first_path)
    # Gateway-style pin-first resolution maps every slug to board B. Accounting
    # must still inspect physical A, counting each DB once, including B itself.
    monkeypatch.setenv("HERMES_KANBAN_DB", str(kb.kanban_db_path(board="board-b")))
    (kb.kanban_home() / "config.yaml").write_text(
        "kanban:\n  max_in_progress: 2\n  max_in_progress_per_profile: 1\n",
    )
    with kb.pin_first_board_resolution(), kbc.connect_closing(board="board-b") as second:
        alpha = kb.create_task(second, title="waiting alpha", assignee="alpha", priority=10)
        beta = kb.create_task(second, title="waiting beta", assignee="beta")
        calls = []

        def dispatch(*, dry_run=True):
            return kbd.dispatch_once(
                second, board="board-b",
                dry_run=dry_run, reconcile_orphans=False,
                spawn_fn=lambda task, workspace, board=None: calls.append(task.id),
                # Omitted caps must resolve config for daemon/dashboard.
            )

        if failure:
            with monkeypatch.context() as patch:
                if failure.startswith("lock_"):
                    real_open = Path.open

                    def unavailable_lock(path, *args, **kwargs):
                        if path.name == ".dispatch-admission.lock":
                            error = FileNotFoundError if failure == "lock_missing" else PermissionError
                            raise error("admission lock unavailable")
                        return real_open(path, *args, **kwargs)

                    patch.setattr(Path, "open", unavailable_lock)
                elif failure == "inventory_denied":
                    real_iterdir = Path.iterdir

                    def unavailable_inventory(path):
                        if path == kb.boards_root():
                            raise PermissionError("board inventory unavailable")
                        return real_iterdir(path)

                    patch.setattr(Path, "iterdir", unavailable_inventory)
                elif failure == "database_unreadable":
                    real_connect = sqlite_safe_read.connect_tracked

                    def unavailable_database(path, **kwargs):
                        if kwargs.get("tracking_path") == first_path.resolve():
                            raise sqlite3.OperationalError("unable to open database file")
                        return real_connect(path, **kwargs)

                    patch.setattr(sqlite_safe_read, "connect_tracked", unavailable_database)
                elif failure == "database_missing":
                    real_lstat = Path.lstat

                    def missing_database(path, *args, **kwargs):
                        if path == first_path:
                            raise FileNotFoundError("known board database missing")
                        return real_lstat(path, *args, **kwargs)

                    patch.setattr(Path, "lstat", missing_database)
                else:
                    bad_alias = kb.boards_root() / "bad-alias"
                    bad_alias.mkdir()
                    if failure == "hardlink_alias":
                        os.link(first_path, bad_alias / "kanban.db")
                    else:
                        (bad_alias / "kanban.db").symlink_to(bad_alias / "missing.db")
                try:
                    refused = dispatch(dry_run=False)
                    assert refused.spawned == []
                    assert calls == []
                    assert kb.get_task(second, alpha).claim_lock is None
                    assert kb.get_task(second, beta).claim_lock is None
                    assert refused.skipped_locked == failure.startswith("lock_")
                finally:
                    if failure in {"dangling_alias", "hardlink_alias"}:
                        for entry in bad_alias.iterdir():
                            entry.unlink()  # Include SQLite sidecars owned by this fixture.
                        bad_alias.rmdir()

        eligible = dispatch()
        assert eligible.skipped_per_profile_capped == [(alpha, "alpha", 1)]
        assert [task for task, *_ in eligible.spawned] == [beta]
        admitted = dispatch(dry_run=False)
        assert [task for task, *_ in admitted.spawned] == [beta]
        assert calls == [beta]
        assert dispatch().spawned == []  # Total 2, even across boards.

        # Finish A and close its connection before the next capacity snapshot.
        with closing(sqlite3.connect(first_path, isolation_level=None)) as first:
            first.execute(
                "UPDATE tasks SET status = 'done', claim_lock = NULL WHERE id = ?", (running,),
            )
        released = dispatch(dry_run=False)
        assert [task for task, *_ in released.spawned] == [alpha]
        assert released.skipped_per_profile_capped == []
        assert calls == [beta, alpha]
        assert kb.get_task(second, alpha).status == "running"


@pytest.mark.platforms("posix")
@pytest.mark.parametrize("backing", ["file", "db-symlink", "dir-symlink"])
def test_legacy_archive_requires_restoration_before_admission(
    fake_executor_dispatch,
    isolated_kanban_home_with_profiles, monkeypatch, caplog, backing,
):
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd

    kb.create_board("legacy")
    kb.create_board("board-b")
    original = kb.board_dir("legacy")
    external = kb.kanban_home() / "external-legacy"
    if backing == "db-symlink":
        external.mkdir()
        (original / "kanban.db").rename(external / "kanban.db")
        (original / "kanban.db").symlink_to(external / "kanban.db")
    elif backing == "dir-symlink":
        original.rename(external)
        original.symlink_to(external, target_is_directory=True)
    with kbc.connect_closing(board="legacy") as first:
        running = kb.create_task(first, title="legacy owned work", assignee="alpha")
        owned = kb.claim_task(first, running)
        assert owned is not None
    archived = kb.boards_root() / "_archived" / "legacy-old"
    archived.parent.mkdir()
    original.rename(archived)
    physical = (archived / "kanban.db").resolve()
    inode = physical.stat().st_ino
    # An external pin may inventory the same inode before its archived alias.
    monkeypatch.setenv("HERMES_KANBAN_DB", str(physical))
    with kbc.connect_closing(board="board-b") as second:
        waiting = kb.create_task(second, title="waiting beta", assignee="beta")
        caplog.clear()
        refused = kbd.dispatch_once(
            second, board="board-b", spawn_fn=_fake_spawn, reconcile_orphans=False,
            max_in_progress=2, max_in_progress_per_profile=1,
        )
        assert refused.spawned == []
        assert kb.get_task(second, waiting).current_run_id is None
        assert any(record.levelname == "WARNING" for record in caplog.records)
        with closing(sqlite3.connect(physical)) as frozen:
            assert frozen.execute(
                "SELECT status, claim_lock, current_run_id FROM tasks WHERE id = ?", (running,),
            ).fetchone() == ("running", owned.claim_lock, owned.current_run_id)
        archived.rename(original)
        assert (original / "kanban.db").resolve().stat().st_ino == inode
        monkeypatch.setenv("HERMES_KANBAN_DB", str(kb.kanban_db_path(board="legacy")))
        with kbc.connect_closing(board="legacy") as restored:
            assert kb.complete_task(
                restored, running, expected_run_id=owned.current_run_id,
                summary="restored legacy work completed",
            )
        resumed = kbd.dispatch_once(
            second, board="board-b", spawn_fn=_fake_spawn, reconcile_orphans=False,
            max_in_progress=2, max_in_progress_per_profile=1,
        )
        assert [task for task, *_ in resumed.spawned] == [waiting]


def _competing_dispatch(home, board, hold_preparation, prepared, release, output):
    """A competing process cannot enter the tick before the winning claim."""
    os.environ["HERMES_HOME"] = home
    os.environ["HERMES_KANBAN_HOME"] = home
    os.environ.pop("HERMES_KANBAN_DB", None)
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd

    grants = []

    check_guard = kbd.check_respawn_guard

    def prepare(*args, **kwargs):
        if hold_preparation:
            prepared.set()
            assert release.wait(30), "parent did not release worker preparation"
        return check_guard(*args, **kwargs)

    def observe_claim(task, workspace, board=None):
        assert task.current_run_id and task.claim_lock
        grants.append(task.id)
        return os.getpid()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(kbd, "_memory_pressure_level", lambda: "ok")
        patch.setattr(kbd, "_require_autonomous_worker_capacity", lambda: None)
        patch.setattr(kbd, "reconcile_orphan_worker_scopes", lambda *a, **k: [])
        patch.setattr("hermes_cli.kanban_worker_preflight.require_guarded_executor", lambda: None)
        patch.setattr(kbd, "check_respawn_guard", prepare)
        with kbc.connect_closing(board=board) as conn:
            result = kbd.dispatch_once(
                conn, spawn_fn=observe_claim, board=board, max_in_progress=2, max_in_progress_per_profile=1,
                reconcile_orphans=False,
            )
        output.put((board, result.skipped_locked, result.spawned, grants))


def test_cross_process_gate_covers_ready_check_until_claim(
    isolated_kanban_home_with_profiles,
):
    """Another board or manual claimant cannot consume the slot while A admits the card."""
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd

    tasks = {}
    for board in ("board-a", "board-b"):
        kb.create_board(board)
        with kbc.connect_closing(board=board) as conn:
            tasks[board] = kb.create_task(conn, title=board, assignee="alpha")
    kb.create_board("direct-claims")
    direct = {}
    with kbc.connect_closing(board="direct-claims") as conn:
        for lane in ("ready", "review"):
            task_id = kb.create_task(conn, title=lane, assignee="alpha")
            conn.execute("UPDATE tasks SET status = ? WHERE id = ?", (lane, task_id))
            direct[lane] = task_id
    ctx = multiprocessing.get_context("spawn")
    prepared, release, output = ctx.Event(), ctx.Event(), ctx.Queue()
    processes = [
        ctx.Process(
            target=_competing_dispatch,
            args=(str(kb.kanban_home()), board, board == "board-a", prepared, release, output),
        )
        for board in tasks
    ]
    try:
        processes[0].start()
        assert prepared.wait(30), "first dispatcher never reached preparation"
        with kbc.connect_closing(board="board-a") as conn:
            assert kb.get_task(conn, tasks["board-a"]).claim_lock is None
        with kbc.connect_closing(board="direct-claims") as conn:
            for lane, claim in (("ready", kb.claim_task), ("review", kb.claim_review_task)):
                assert claim(conn, direct[lane]) is None
                task = kb.get_task(conn, direct[lane])
                assert task.status == lane and task.claim_lock is None
                assert conn.execute(
                    "SELECT COUNT(*) FROM task_runs WHERE task_id = ?", (direct[lane],),
                ).fetchone()[0] == 0
        processes[1].start()
        losing_board, locked, spawned, grants = output.get(timeout=30)
        assert losing_board == "board-b"
        assert locked and not spawned and not grants
        release.set()
        winning_board, locked, spawned, grants = output.get(timeout=30)
        assert winning_board == "board-a" and not locked
        assert [task for task, *_ in spawned] == grants == [tasks["board-a"]]
        for process in processes:
            process.join(timeout=30)
            assert process.exitcode == 0
        with kbc.connect_closing(board="board-b") as conn:
            held = kbd.dispatch_once(
                conn, board="board-b", dry_run=True,
                max_in_progress=2, max_in_progress_per_profile=1,
            )
            assert held.skipped_per_profile_capped == [(tasks["board-b"], "alpha", 1)]
        with kbc.connect_closing(board="board-a") as conn:
            conn.execute(
                "UPDATE tasks SET status = 'done', claim_lock = NULL WHERE id = ?",
                (tasks["board-a"],),
            )
        with kbc.connect_closing(board="board-b") as conn:
            eligible = kbd.dispatch_once(
                conn, board="board-b", dry_run=True,
                max_in_progress=2, max_in_progress_per_profile=1,
            )
            assert [task for task, *_ in eligible.spawned] == [tasks["board-b"]]
    finally:
        release.set()
        for process in processes:
            if process.pid is not None:
                if process.is_alive():
                    process.terminate()
                process.join(timeout=30)
        output.close()
        output.join_thread()


@pytest.mark.parametrize("limits,expected", [
    ({}, {"alpha": 0, "beta": 1}),
    ({"max_in_progress": None, "max_in_progress_per_profile": None}, {"alpha": 2, "beta": 2}),
    ({"max_in_progress": 3, "max_in_progress_per_profile": 2}, {"alpha": 1, "beta": 1}),
])
def test_omitted_limits_inherit_config_but_explicit_cached_limits_do_not(
    isolated_kanban_home_with_profiles, limits, expected,
):
    kb = isolated_kanban_home_with_profiles
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli import kanban_db_dispatch as kbd

    kb.create_board("busy")
    kb.create_board("ready")
    with kbc.connect_closing(board="busy") as conn:
        task = kb.create_task(conn, title="running alpha", assignee="alpha")
        assert kb.claim_task(conn, task) is not None
    (kb.kanban_home() / "config.yaml").write_text(
        "kanban:\n  max_in_progress: 2\n  max_in_progress_per_profile: 1\n",
    )
    with kbc.connect_closing(board="ready") as conn:
        for profile in ("alpha", "alpha", "beta", "beta"):
            kb.create_task(conn, title=profile, assignee=profile)
        result = kbd.dispatch_once(conn, board="ready", dry_run=True, **limits)
    assignees = [profile for _, profile, _ in result.spawned]
    assert {profile: assignees.count(profile) for profile in expected} == expected
