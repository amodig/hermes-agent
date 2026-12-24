"""Host-level concurrency accounting + review-lane fairness (OOF-30 review).

Three gaps found in review of the original memory-guard PR:

1. The standalone daemon path (``hermes kanban daemon --force`` /
   :func:`hermes_cli.kanban_db_dispatch.run_daemon`) never resolved
   ``kanban.max_in_progress`` at all — the one shipped entry point that
   could still fan out an entire backlog in a single tick.
2. ``max_in_progress`` was enforced per-board while the gateway dispatcher
   ticks every active board — N boards multiplied the host budget by N.
3. The ready loop consumed the entire shared spawn budget before the
   review loop ran, so a sustained ready backlog starved autonomous
   reviews indefinitely.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

import pytest

from tests.hermes_cli.test_kanban_per_profile_cap import fake_executor_dispatch

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_dispatch as kbd
from hermes_cli import kanban_db_connect as kbc


@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    """Isolated HERMES_HOME with an empty kanban DB."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.setattr(kbd, "_memory_pressure_level", lambda: "ok")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home


def _set_task_status(conn: sqlite3.Connection, task_id: str, status: str) -> None:
    conn.execute("UPDATE tasks SET status = ? WHERE id = ?", (status, task_id))


def _fake_spawn_factory(spawns: list):
    def fake_spawn(task, workspace, board=None):
        spawns.append(task.id)
        return 42
    return fake_spawn


# ---------------------------------------------------------------------------
# 1. Standalone daemon resolves max_in_progress (P1a)
# ---------------------------------------------------------------------------


def test_run_daemon_resolves_and_passes_max_in_progress(
    kanban_home, monkeypatch,
):
    """The daemon tick must pass a resolved cap into dispatch_once.

    Regression guard for the OOF-30 review finding: ``run_daemon`` only
    forwarded ``max_spawn`` — with no explicit ``--max`` (the shipped
    systemd shape) nothing capped the tick even though the gateway and
    ``hermes kanban dispatch`` paths both resolved the memory-derived
    default.
    """
    captured: dict = {}
    stop = threading.Event()

    def fake_dispatch_once(conn, **kwargs):
        captured.update(kwargs)
        return kb.DispatchResult()

    monkeypatch.setattr(kbd, "dispatch_once", fake_dispatch_once)
    # No explicit config → the derived default must flow through.
    monkeypatch.setattr("hermes_cli.config.load_config_readonly", dict)
    monkeypatch.setattr(kbd, "derive_default_max_in_progress", lambda sample=None: 3)

    def on_tick(res):
        stop.set()

    kbd.run_daemon(interval=0.01, stop_event=stop, on_tick=on_tick)

    assert captured.get("max_in_progress") == 3




def test_configured_max_in_progress_parsing(monkeypatch):
    import hermes_cli.config as cfgmod

    # Isolate the config parse from the memory-derived fallback.
    monkeypatch.setattr(kbd, "derive_default_max_in_progress", lambda sample=None: None)

    cases = [
        ({"kanban": {"max_in_progress": 4}}, 4),
        ({"kanban": {"max_in_progress": "5"}}, 5),
        ({"kanban": {"max_in_progress": 0}}, None),
        ({"kanban": {"max_in_progress": -2}}, None),
        ({"kanban": {"max_in_progress": "lots"}}, None),
        ({"kanban": {}}, None),
        ({}, None),
    ]
    for config, expected in cases:
        monkeypatch.setattr(
            cfgmod, "load_config_readonly", lambda c=config: c
        )
        assert kbd.resolve_dispatch_caps()["max_in_progress"] == expected, config


# ---------------------------------------------------------------------------
# 2. max_in_progress counts running work on ALL boards (P1b)
# ---------------------------------------------------------------------------


def test_max_in_progress_counts_other_boards(
    kanban_home, all_assignees_spawnable,
):
    """Workers running on another board consume the same host budget."""
    kb.create_board("second")

    # Two workers already running on the second board.
    with kbc.connect(board="second") as conn:
        for title in ("busy-1", "busy-2"):
            tid = kb.create_task(conn, title=title, assignee="alice")
            assert kb.claim_task(conn, tid) is not None

    spawns: list = []
    with kbc.connect() as conn:
        kb.create_task(conn, title="wants-to-run", assignee="alice")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=2,
        )

    # Host budget (2) already consumed by the second board → nothing spawns.
    assert not spawns
    assert not res.spawned


def test_max_in_progress_partial_budget_across_boards(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable,
):
    kb.create_board("second")

    with kbc.connect(board="second") as conn:
        tid = kb.create_task(conn, title="busy", assignee="alice")
        assert kb.claim_task(conn, tid) is not None

    spawns: list = []
    with kbc.connect() as conn:
        for title in ("a", "b", "c"):
            kb.create_task(conn, title=title, assignee="alice")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=2,
        )

    # 1 running elsewhere + budget 2 → exactly one new spawn here.
    assert len(spawns) == 1
    assert len(res.spawned) == 1


def test_count_running_tasks_other_boards_fails_open(
    kanban_home, monkeypatch,
):
    """A broken board enumeration must not brick dispatch (returns 0)."""
    monkeypatch.setattr(
        kb, "list_boards",
        lambda **k: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    assert kbd.count_running_tasks_other_boards() == 0


# health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
def test_max_spawn_stays_per_board(fake_executor_dispatch, kanban_home, all_assignees_spawnable):
    """``max_spawn`` keeps its historical per-board semantics."""
    kb.create_board("second")
    with kbc.connect(board="second") as conn:
        tid = kb.create_task(conn, title="busy", assignee="alice")
        assert kb.claim_task(conn, tid) is not None

    spawns: list = []
    with kbc.connect() as conn:
        kb.create_task(conn, title="a", assignee="alice")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_spawn=1,
        )

    # The other board's worker does NOT count against max_spawn.
    assert len(spawns) == 1
    assert len(res.spawned) == 1


# ---------------------------------------------------------------------------
# 3. Review lane cannot be starved by a sustained ready backlog (P2)
# ---------------------------------------------------------------------------


def _park_in_review(conn: sqlite3.Connection, title: str, assignee: str) -> str:
    tid = kb.create_task(conn, title=title, assignee=assignee)
    _set_task_status(conn, tid, "review")
    return tid


def test_review_lane_gets_first_service_under_ready_backlog(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable, monkeypatch,
):
    import hermes_cli.config as cfgmod
    monkeypatch.setattr(
        cfgmod, "load_config",
        lambda *a, **k: {"kanban": {"review_dispatch": True}},
    )

    spawns: list = []
    with kbc.connect() as conn:
        for title in ("ready-1", "ready-2", "ready-3"):
            kb.create_task(conn, title=title, assignee="alice")
        review_id = _park_in_review(conn, "review-me", "reviewer")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=2,
        )

    spawned_ids = [s[0] for s in res.spawned]
    # Budget 2: one review followed by READY — never 2×READY.
    assert len(spawned_ids) == 2
    assert review_id in spawned_ids


def _guard_review_row(conn: sqlite3.Connection, review_id: str) -> dict:
    """Latest run ``rate_limited`` → ``check_respawn_guard`` returns a cooldown."""
    now = int(time.time())
    with kb.write_txn(conn):
        conn.execute(
            "INSERT INTO task_runs (task_id, profile, status, outcome, "
            "started_at, ended_at) VALUES (?, 'reviewer', 'rate_limited', "
            "'rate_limited', ?, ?)",
            (review_id, now, now),
        )
    assert kbd.check_respawn_guard(conn, review_id, lane="review") == "rate_limit_cooldown"
    return {"max_in_progress": 1}


def _cap_review_row(conn: sqlite3.Connection, review_id: str) -> dict:
    """``reviewer`` already has one running worker → the review row is per-profile capped."""
    busy_id = kb.create_task(conn, title="busy", assignee="reviewer")
    assert kb.claim_task(conn, busy_id) is not None
    return {"max_in_progress": 2, "max_in_progress_per_profile": 1}


@pytest.mark.parametrize("make_unspawnable", [_guard_review_row, _cap_review_row])
def test_unspawnable_review_does_not_consume_the_only_ready_slot(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable, monkeypatch, make_unspawnable,
):
    """A guarded or profile-capped review must leave capacity for READY."""
    import hermes_cli.config as cfgmod

    monkeypatch.setattr(
        cfgmod, "load_config",
        lambda *a, **k: {"kanban": {"review_dispatch": True}},
    )

    spawns: list = []
    with kbc.connect() as conn:
        ready_id = kb.create_task(conn, title="ready-now", assignee="alice")
        review_id = _park_in_review(conn, "review-unspawnable", "reviewer")
        caps = make_unspawnable(conn, review_id)
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), **caps,
        )

    assert [task_id for task_id, *_ in res.spawned] == [ready_id]


def test_unguarded_review_gets_the_only_ready_slot(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable, monkeypatch,
):
    """A dispatchable review card still receives the single shared slot."""
    import hermes_cli.config as cfgmod

    monkeypatch.setattr(
        cfgmod, "load_config",
        lambda *a, **k: {"kanban": {"review_dispatch": True}},
    )

    spawns: list = []
    with kbc.connect() as conn:
        kb.create_task(conn, title="ready-now", assignee="alice")
        review_id = _park_in_review(conn, "review-now", "reviewer")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=1,
        )

    assert [task_id for task_id, *_ in res.spawned] == [review_id]


def test_ready_gets_full_budget_when_no_review_work(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable, monkeypatch,
):
    import hermes_cli.config as cfgmod
    monkeypatch.setattr(
        cfgmod, "load_config",
        lambda *a, **k: {"kanban": {"review_dispatch": True}},
    )

    spawns: list = []
    with kbc.connect() as conn:
        for title in ("ready-1", "ready-2", "ready-3"):
            kb.create_task(conn, title=title, assignee="alice")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=2,
        )

    # No review work → ready lane keeps the full budget.
    assert len(res.spawned) == 2


def test_nonspawnable_review_does_not_tax_ready_budget(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, monkeypatch,
):
    """Review tasks parked for humans (no real profile) release the slot."""
    import hermes_cli.config as cfgmod
    import hermes_cli.profiles as profmod

    monkeypatch.setattr(
        cfgmod, "load_config",
        lambda *a, **k: {"kanban": {"review_dispatch": True}},
    )
    # Only 'alice' is a real profile; the review assignee is a human lane.
    monkeypatch.setattr(
        profmod, "profile_exists", lambda name: name == "alice"
    )

    spawns: list = []
    with kbc.connect() as conn:
        for title in ("ready-1", "ready-2"):
            kb.create_task(conn, title=title, assignee="alice")
        _park_in_review(conn, "human-review", "some-human")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=2,
        )

    # Human-lane review is not spawnable; READY gets both slots.
    assert len(res.spawned) == 2


def test_review_budget_still_bounded_by_shared_cap(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable, monkeypatch,
):
    """The review opportunity grants no extra slots beyond the shared cap."""
    import hermes_cli.config as cfgmod
    monkeypatch.setattr(
        cfgmod, "load_config",
        lambda *a, **k: {"kanban": {"review_dispatch": True}},
    )

    spawns: list = []
    with kbc.connect() as conn:
        kb.create_task(conn, title="ready-1", assignee="alice")
        for i in range(3):
            _park_in_review(conn, f"review-{i}", "reviewer")
        res = kbd.dispatch_once(
            conn, spawn_fn=_fake_spawn_factory(spawns), max_in_progress=2,
        )

    # Budget 2 total across both lanes.
    assert len(res.spawned) == 2


@pytest.mark.parametrize("change", ["moved", "unavailable", "claimed_elsewhere"])
def test_handoff_change_during_preparation_cancels_without_grant(
    # health: allow F811 -- pytest injects fake_executor_dispatch by imported fixture name
    fake_executor_dispatch,
    kanban_home, all_assignees_spawnable, monkeypatch, tmp_path, change,
):
    from types import SimpleNamespace
    from tests.hermes_cli.test_kanban_handoff import _repo, _lane, _commit, _git

    monkeypatch.setattr(kbd, "review_dispatch_enabled", lambda: True)
    repo, base, branch = _repo(tmp_path)
    prepared, claims = [], []
    changed_head = None
    with kbc.connect() as conn:
        parent, review = _lane(conn, repo, branch)
        implementation = kb.claim_task(conn, parent)
        assert implementation is not None
        approved_head = _commit(repo)
        assert kb.complete_task(
            conn, parent, expected_run_id=implementation.current_run_id,
            summary="implemented src/changed.py",
            metadata={"base_sha": base, "head_sha": approved_head},
        )
        # A typed review needs a repository even with a stand-in worker. Resolve
        # its real candidate checkout before racing the parent's handoff.
        conn.execute(
            "UPDATE tasks SET workspace_kind = 'worktree', workspace_path = ?, "
            "branch_name = NULL WHERE id = ?", (str(repo), review),
        )
        ready = kb.create_task(conn, title="ready", assignee="alice")

        def prepare(connection, board, claim, task, workspace, branch, ttl, candidate, pair):
            nonlocal changed_head
            prepared.append(task.id)
            if task.id == review:
                assert _git(Path(workspace), "rev-parse", "HEAD") == approved_head
                if change == "claimed_elsewhere":
                    with kbc.connect() as other:
                        assert kb.claim_review_task(other, review, claimer="other:reviewer") is not None
                if change == "unavailable":
                    repo.rename(tmp_path / "temporarily-unavailable")
                else:
                    changed_head = _commit(repo, "src/moved.py")
            claimed = claim(connection, task.id, expected_task=task, expect_assignee=task.assignee)
            if claimed is not None:
                claims.append(task.id)
            return claimed

        handoff = SimpleNamespace(require_owner=lambda _: None, prepare=prepare)
        monkeypatch.setattr(kbd, "refuse_unresolved_model", lambda *args: None)
        result = kbd.dispatch_once(conn, max_in_progress=1, board="default", _embedded=handoff)
        expected = [] if change == "claimed_elsewhere" else [ready]
        assert prepared == [review, *expected]
        assert [tid for tid, *_ in result.spawned] == expected
        assert claims == expected
        if change == "claimed_elsewhere":
            assert result.handoff_refused == [], "a competing claim is not our handoff refusal"
            assert kb.get_task(conn, review).claim_lock == "other:reviewer"
        else:
            assert kb.get_task(conn, review).current_run_id is None
            assert conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id = ?", (review,),
            ).fetchone()[0] == 0
            assert len(result.handoff_refused) == 1
            refusal = result.handoff_refused[0]
            assert refusal["task_id"] == review and refusal["parent_id"] == parent
            assert refusal["expected_head_sha"] == approved_head
            assert refusal["kind"] == (
                "handoff_unverifiable" if change == "unavailable" else "handoff_head_moved"
            )
            if change == "moved":
                assert refusal["actual_head_sha"] == changed_head
