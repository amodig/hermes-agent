# health: allow FILE_LINES -- exercise guarded board projections and concurrent edits through the same mounted dashboard fixture
"""Tests for the Kanban dashboard plugin backend (plugins/kanban/dashboard/plugin_api.py).

The plugin mounts as /api/plugins/kanban/ inside the dashboard's FastAPI app,
but here we attach its router to a bare FastAPI instance so we can test the
REST surface without spinning up the whole dashboard.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import subprocess
import shutil
import sys
import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _load_plugin_router():
    """Dynamically load plugins/kanban/dashboard/plugin_api.py and return its router."""
    repo_root = Path(__file__).resolve().parents[2]
    plugin_file = repo_root / "plugins" / "kanban" / "dashboard" / "plugin_api.py"
    assert plugin_file.exists(), f"plugin file missing: {plugin_file}"

    spec = importlib.util.spec_from_file_location(
        "hermes_dashboard_plugin_kanban_test", plugin_file,
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod.router

@pytest.fixture
def kanban_home(tmp_path, monkeypatch):
    """Isolated HERMES_HOME with an empty kanban DB."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home

@pytest.fixture
def client(kanban_home):
    app = FastAPI()
    app.include_router(_load_plugin_router(), prefix="/api/plugins/kanban")
    return TestClient(app)

# ---------------------------------------------------------------------------
# GET /board on an empty DB
# ---------------------------------------------------------------------------

def test_board_empty(client):
    r = client.get("/api/plugins/kanban/board")
    assert r.status_code == 200
    data = r.json()
    # All canonical columns present (triage + the rest), each empty.
    names = [c["name"] for c in data["columns"]]
    assert set(names) == kb.VALID_STATUSES - {"archived"}
    for expected in ("triage", "todo", "scheduled", "ready", "running", "blocked", "done"):
        assert expected in names, f"missing column {expected}: {names}"
    assert all(len(c["tasks"]) == 0 for c in data["columns"])
    assert data["tenants"] == []
    # Assignee lanes union task-holders with profiles on disk, so the
    # implicit `default` profile that the fixture's HERMES_HOME creates is
    # present even on an empty board (no task-holders yet).
    assert data["assignees"] == ["default"]
    assert data["latest_event_id"] == 0

# ---------------------------------------------------------------------------
# POST /tasks then GET /board sees it
# ---------------------------------------------------------------------------

def test_create_task_appears_on_board(client):
    r = client.post(
        "/api/plugins/kanban/tasks",
        json={
            "title": "Research LLM caching",
            "assignee": "researcher",
            "priority": 3,
            "tenant": "acme",
        },
    )
    assert r.status_code == 200, r.text
    task = r.json()["task"]
    assert task["title"] == "Research LLM caching"
    assert task["assignee"] == "researcher"
    assert task["status"] == "ready"  # no parents -> immediately ready
    assert task["priority"] == 3
    assert task["tenant"] == "acme"
    task_id = task["id"]

    # Board now lists it under 'ready'.
    r = client.get("/api/plugins/kanban/board")
    assert r.status_code == 200
    data = r.json()
    ready = next(c for c in data["columns"] if c["name"] == "ready")
    assert len(ready["tasks"]) == 1
    assert ready["tasks"][0]["id"] == task_id
    assert "acme" in data["tenants"]
    assert "researcher" in data["assignees"]


def test_board_cards_include_lifecycle_and_dependency_projections(client):
    parent = client.post(
        "/api/plugins/kanban/tasks", json={"title": "parent"},
    ).json()["task"]
    child = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "child", "parents": [parent["id"]]},
    ).json()["task"]

    board = client.get("/api/plugins/kanban/board").json()
    card = next(
        task
        for column in board["columns"]
        for task in column["tasks"]
        if task["id"] == child["id"]
    )

    assert card["lifecycle"]["acceptance"] == "not_applicable"
    assert card["dependencies"]["satisfied"] is False
    assert card["dependencies"]["blockers"][0]["parent_id"] == parent["id"]


def test_lifecycle_projections_batch_shared_snapshot(client):
    parent = client.post(
        "/api/plugins/kanban/tasks", json={"title": "parent"},
    ).json()["task"]
    child = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "child", "parents": [parent["id"]]},
    ).json()["task"]

    with kbc.connect() as conn:
        statements: list[str] = []
        conn.set_trace_callback(
            lambda statement: (
                statements.append(statement)
                if statement.lstrip().upper().startswith("SELECT")
                else None
            )
        )
        lifecycle, dependencies = kb.get_lifecycle_projections(
            conn, [parent["id"], child["id"]],
        )
        conn.set_trace_callback(None)

    assert set(lifecycle) == {parent["id"], child["id"]}
    assert set(dependencies) == {parent["id"], child["id"]}
    assert len(statements) <= 4


def test_projection_cache_scopes_tasks_and_history_to_closure(client):
    from hermes_cli import kanban_lifecycle as lifecycle

    visible = client.post(
        "/api/plugins/kanban/tasks", json={"title": "visible"},
    ).json()["task"]
    unrelated = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "unrelated", "assignee": "worker"},
    ).json()["task"]

    with kbc.connect() as conn:
        assert kb.claim_task(conn, unrelated["id"]) is not None
        cache = lifecycle._ProjectionCache(conn, [visible["id"]])

    assert set(cache.tasks) == {visible["id"]}
    assert unrelated["id"] not in cache.runs_by_task
    assert unrelated["id"] not in cache.events_by_task

def test_projection_cache_excludes_irrelevant_linked_descendants(client):
    from hermes_cli import kanban_lifecycle as lifecycle

    with kbc.connect() as conn:
        implementation = kb.create_task(
            conn,
            title="implementation",
            assignee="implementer",
            initial_status="blocked",
            lifecycle_contract={
                "kind": "code",
                "review_mode": "separate_card",
                "reviewer": "reviewer",
                "validation_required": True,
            },
        )
        review = kb.create_task(
            conn,
            title="review",
            assignee="reviewer",
            initial_status="blocked",
            parents=[implementation],
            lifecycle_contract={"kind": "review", "candidate_task_id": implementation},
        )
        archived_child = kb.create_task(
            conn,
            title="archived child",
            initial_status="blocked",
            parents=[implementation],
        )
        archived_grandchild = kb.create_task(
            conn,
            title="archived grandchild",
            initial_status="blocked",
            parents=[archived_child],
        )
        assert kb.archive_task(conn, archived_grandchild)
        assert kb.archive_task(conn, archived_child)
        validation = kb.create_task(
            conn,
            title="validation",
            assignee="tester",
            initial_status="blocked",
            parents=[review],
            lifecycle_contract={
                "kind": "validation",
                "candidate_task_id": implementation,
            },
        )
        role_cache = lifecycle._ProjectionCache(conn, [validation])
        cache = lifecycle._ProjectionCache(conn, [implementation])
        assert set(role_cache.tasks) == {implementation, review, validation}

    assert set(cache.tasks) == {implementation, review, validation}
    assert archived_child not in cache.tasks
    assert archived_grandchild not in cache.tasks


def test_patch_board_sets_project_directory(client, tmp_path):
    """Board-level default_workdir must be editable after creation."""
    kb.create_board("late-config")
    project_dir = tmp_path / "late-project"
    project_dir.mkdir()

    response = client.patch(
        "/api/plugins/kanban/boards/late-config",
        json={"default_workdir": str(project_dir)},
    )

    assert response.status_code == 200, response.text
    board = response.json()["board"]
    assert board["default_workdir"] == str(project_dir.resolve())
    # The recommendation flips from scratch to a persistent kind so the
    # create-task dialog's workspace default follows the board setting.
    assert board["default_workspace_kind"] == "dir"
    assert kb.read_board_metadata("late-config")["default_workdir"] == str(
        project_dir.resolve()
    )

def test_scheduled_tasks_have_their_own_column_not_todo(client):
    """Scheduled/time-delay tasks must not be silently bucketed into todo."""

    task = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "wait for indexed data", "assignee": "ops"},
    ).json()["task"]

    conn = kbc.connect()
    try:
        with kb.write_txn(conn):
            conn.execute(
                "UPDATE tasks SET status = 'scheduled' WHERE id = ?",
                (task["id"],),
            )
    finally:
        conn.close()

    r = client.get("/api/plugins/kanban/board")
    assert r.status_code == 200
    columns = {c["name"]: c["tasks"] for c in r.json()["columns"]}
    assert any(t["id"] == task["id"] for t in columns["scheduled"])
    assert not any(t["id"] == task["id"] for t in columns["todo"])

def test_tenant_filter(client):
    client.post("/api/plugins/kanban/tasks", json={"title": "A", "tenant": "t1"})
    client.post("/api/plugins/kanban/tasks", json={"title": "B", "tenant": "t2"})

    r = client.get("/api/plugins/kanban/board?tenant=t1")
    counts = {c["name"]: len(c["tasks"]) for c in r.json()["columns"]}
    total = sum(counts.values())
    assert total == 1

    r = client.get("/api/plugins/kanban/board?tenant=t2")
    total = sum(len(c["tasks"]) for c in r.json()["columns"])
    assert total == 1

# ---------------------------------------------------------------------------
# GET /tasks/:id returns body + comments + events + links
# ---------------------------------------------------------------------------

def test_task_detail_includes_links_and_events(client):
    parent = client.post(
        "/api/plugins/kanban/tasks", json={"title": "parent"},
    ).json()["task"]
    child = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "child", "parents": [parent["id"]]},
    ).json()["task"]
    assert child["status"] == "todo"  # parent not done yet

    # Detail for the child shows the parent link.
    r = client.get(f"/api/plugins/kanban/tasks/{child['id']}")
    assert r.status_code == 200
    data = r.json()
    assert data["task"]["id"] == child["id"]
    assert parent["id"] in data["links"]["parents"]

    # Detail for the parent shows the child.
    r = client.get(f"/api/plugins/kanban/tasks/{parent['id']}")
    assert child["id"] in r.json()["links"]["children"]

    # Events exist from creation.
    assert len(data["events"]) >= 1

# ---------------------------------------------------------------------------
# PATCH /tasks/:id — status transitions
# ---------------------------------------------------------------------------

def test_patch_review_lifecycle_preserves_handoff_and_reopens(client):
    secret = "ghp_" + "D" * 40
    task = client.post(
        "/api/plugins/kanban/tasks", json={"title": "review me", "assignee": "builder"},
    ).json()["task"]

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "status": "review",
            "assignee": "reviewer",
            "summary": f"Implementation ready. {secret}",
            "metadata": {"tests_run": 4, "token": secret},
        },
    )
    assert response.status_code == 200, response.text
    assert response.json()["task"]["status"] == "review"
    with kbc.connect() as conn:
        run = kb.latest_run(conn, task["id"])
        assert run is not None
        assert run.outcome == "review_requested"
        assert run.metadata is not None
        assert run.metadata["tests_run"] == 4
        assert secret not in str(run.summary)
        assert secret not in json.dumps(run.metadata)
        review_event = [
            event for event in kb.list_events(conn, task["id"])
            if event.kind == "review_requested"
        ][-1]
        assert secret not in json.dumps(review_event.payload)
        assert review_event.payload is not None
        assert review_event.payload["implementer"] == "builder"
        assert review_event.payload["reviewer"] == "reviewer"

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={"status": "ready"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["task"]["status"] == "ready"
    assert response.json()["task"]["assignee"] == "builder"
    with kbc.connect() as conn:
        assert any(
            event.kind == "review_reopened"
            for event in kb.list_events(conn, task["id"])
        )


def test_patch_expected_version_rejects_side_effects(client):
    task = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "before", "assignee": "old"},
    ).json()["task"]
    stale_version = task["version"]

    refreshed = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "expected_version": stale_version,
            "title": "fresh title",
            "body": "fresh body",
            "priority": 7,
        },
    )
    assert refreshed.status_code == 200, refreshed.text
    updated = refreshed.json()["task"]
    assert (updated["title"], updated["body"], updated["priority"]) == (
        "fresh title", "fresh body", 7,
    )
    assert updated["version"] > stale_version

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "expected_version": stale_version,
            "assignee": "new",
            "title": "stale title",
            "body": "stale body",
            "priority": 99,
        },
    )
    assert response.status_code == 409
    current = client.get(f"/api/plugins/kanban/tasks/{task['id']}").json()["task"]
    assert current["assignee"] == "old"
    assert current["title"] == "fresh title"
    assert current["body"] == "fresh body"
    assert current["priority"] == 7
    assert current["version"] == updated["version"]

@pytest.mark.parametrize("status", ["done", "review"])
@pytest.mark.parametrize("kind", ["code", "general"])
def test_patch_terminal_status_requires_separate_initial_contract_binding(
    client, tmp_path, status, kind,
):
    repo = tmp_path / "binding-repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    git("config", "user.email", "dashboard@example.invalid")
    git("config", "user.name", "Dashboard Test")
    (repo / "README").write_text("base\n", encoding="utf-8")
    git("add", "README")
    git("commit", "-qm", "base")
    head_sha = git("rev-parse", "HEAD")
    contract = {"kind": kind}
    if kind == "code":
        contract.update(
            review_mode="same_card" if status == "review" else "separate_card",
            reviewer="reviewer",
            validation_required=False,
        )
    response = client.post(
        "/api/plugins/kanban/tasks",
        json={
            "title": "historical task",
            "body": "original goal",
            "assignee": "builder",
            "workspace_kind": "dir",
            "workspace_path": str(repo),
        },
    )
    assert response.status_code == 200, response.text
    task_id = response.json()["task"]["id"]
    url = f"/api/plugins/kanban/tasks/{task_id}"
    with kbc.connect() as conn:
        with kb.write_txn(conn):
            # Historical rows predate the explicit general-contract default.
            conn.execute(
                "UPDATE tasks SET lifecycle_contract = NULL WHERE id = ?", (task_id,),
            )
        before_task = kb.get_task(conn, task_id)
    before = client.get(url).json()

    response = client.patch(
        url,
        json={
            "expected_version": before_task.version,
            "status": status,
            "lifecycle_contract": contract,
            "assignee": "new-builder",
            "priority": 7,
            "summary": "handoff",
        },
    )
    assert response.status_code == 409, response.text
    with kbc.connect() as conn:
        assert kb.get_task(conn, task_id) == before_task
    refused = client.get(url).json()
    assert refused["task"]["version"] == before_task.version
    assert refused["events"] == before["events"]
    assert refused["runs"] == before["runs"]

    response = client.patch(
        url,
        json={
            "expected_version": before_task.version,
            "lifecycle_contract": contract,
            "reason": "classify historical task",
        },
    )
    assert response.status_code == 200, response.text
    bound = response.json()["task"]
    assert bound["lifecycle_contract"] == contract
    assert bound["status"] == "ready"
    assert bound["version"] == before_task.version + 1

    # Resending unchanged goal/contract fields is not another binding or edit.
    response = client.patch(
        url,
        json={
            "expected_version": bound["version"],
            "status": status,
            "lifecycle_contract": bound["lifecycle_contract"],
            "title": bound["title"],
            "body": bound["body"],
            "summary": "handoff",
            "metadata": {"base_sha": head_sha, "head_sha": head_sha},
        },
    )
    assert response.status_code == 200, response.text
    updated = response.json()["task"]
    assert updated["status"] == status
    assert updated["lifecycle_contract"] == contract
    assert updated["version"] == bound["version"] + 1
    persisted = client.get(url).json()["task"]
    assert persisted["status"] == status
    assert persisted["version"] == updated["version"]


def test_patch_typed_completion_rejects_combined_goal_edit(client):
    task = client.post(
        "/api/plugins/kanban/tasks",
        json={
            "title": "typed implementation",
            "body": "original goal",
            "assignee": "builder",
            "lifecycle_contract": {
                "kind": "code",
                "review_mode": "separate_card",
                "reviewer": "reviewer",
                "validation_required": False,
            },
        },
    ).json()["task"]

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "status": "done",
            "title": "revised goal",
            "body": "revised body",
            "metadata": {"base_sha": "base", "head_sha": "head"},
        },
    )
    assert response.status_code == 409
    current = client.get(f"/api/plugins/kanban/tasks/{task['id']}").json()["task"]
    assert current["status"] == "ready"
    assert current["title"] == "typed implementation"
    assert current["body"] == "original goal"


def test_patch_typed_review_rejects_combined_goal_edit(client, tmp_path):
    repo = tmp_path / "review-repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    git("config", "user.email", "dashboard@example.invalid")
    git("config", "user.name", "Dashboard Test")
    (repo / "README").write_text("base\n", encoding="utf-8")
    git("add", "README")
    git("commit", "-qm", "base")
    head_sha = git("rev-parse", "HEAD")

    task = client.post(
        "/api/plugins/kanban/tasks",
        json={
            "title": "typed implementation",
            "body": "original goal",
            "assignee": "builder",
            "workspace_kind": "dir",
            "workspace_path": str(repo),
            "lifecycle_contract": {
                "kind": "code",
                "review_mode": "same_card",
                "reviewer": "reviewer",
                "validation_required": False,
            },
        },
    ).json()["task"]

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "status": "review",
            "assignee": "reviewer",
            "title": "revised goal",
            "body": "revised body",
            "summary": "ready for review",
            "metadata": {"base_sha": head_sha, "head_sha": head_sha},
        },
    )
    assert response.status_code == 409
    current = client.get(f"/api/plugins/kanban/tasks/{task['id']}").json()["task"]
    assert current["status"] == "ready"
    assert current["assignee"] == "builder"
    assert current["title"] == "typed implementation"
    assert current["body"] == "original goal"

    url = f"/api/plugins/kanban/tasks/{task['id']}"
    review = client.patch(
        url, json={
            "status": "review", "assignee": "reviewer",
            "summary": "ready for review",
            "metadata": {"base_sha": head_sha, "head_sha": head_sha},
        },
    )
    assert review.status_code == 200, review.text
    with kbc.connect() as conn:
        claimed = kb.claim_review_task(conn, task["id"], claimer="reviewer:test")
        assert claimed is not None
        before = tuple(conn.iterdump())
    response = client.patch(
        url, json={
            "status": "blocked", "block_reason": "human decision needed",
            "title": "revised implementation goal", "expected_version": claimed.version,
        },
    )
    assert response.status_code == 409
    with kbc.connect() as conn:
        assert tuple(conn.iterdump()) == before
    blocked = client.patch(
        url, json={"status": "blocked", "block_reason": "human decision needed"},
    )
    assert blocked.status_code == 200, blocked.text
    assert blocked.json()["task"]["status"] == "blocked"
    with kbc.connect() as conn:
        assert kb.get_task(conn, task["id"]).candidate_run_id == claimed.candidate_run_id



def test_patch_expected_version_is_atomic_across_intervening_mutation(client, monkeypatch):
    task = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "before", "assignee": "old"},
    ).json()["task"]
    original_assign = kb.assign_task

    def interleaved_assign(conn, task_id, profile):
        assert kb.update_task(
            conn,
            task_id,
            expected_version=task["version"],
            reason="intervening edit",
            title="intervening title",
        )
        return original_assign(conn, task_id, profile)

    monkeypatch.setattr(kb, "assign_task", interleaved_assign)
    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "expected_version": task["version"],
            "assignee": "new",
            "title": "requested title",
        },
    )

    assert response.status_code == 409
    current = client.get(f"/api/plugins/kanban/tasks/{task['id']}").json()["task"]
    assert current["version"] == task["version"]
    assert current["title"] == "before"
    assert current["assignee"] == "old"



@pytest.mark.parametrize(
    ("patch", "field", "expected"),
    [
        ({"assignee": "new"}, "assignee", "new"),
        ({"status": "blocked", "block_reason": "manual"}, "status", "blocked"),
        ({"priority": 7}, "priority", 7),
        ({"model_override": "test-model"}, "model_override", "test-model"),
        ({"reasoning_effort": "high"}, "reasoning_effort", "high"),
    ],
)
def test_patch_expected_version_advances_direct_mutations(
    client, patch, field, expected
):
    task = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "versioned mutation", "assignee": "old"},
    ).json()["task"]
    stale_version = task["version"]

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json=patch,
    )
    assert response.status_code == 200, response.text
    updated = response.json()["task"]
    assert updated[field] == expected
    assert updated["version"] == stale_version + 1

    stale = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={"expected_version": stale_version, "priority": 99},
    )
    assert stale.status_code == 409
    current = client.get(f"/api/plugins/kanban/tasks/{task['id']}").json()["task"]
    assert current[field] == expected
    assert current["version"] == stale_version + 1


@pytest.mark.parametrize("edit_goal", [False, True])
def test_patch_block_unblock_uses_transition_version_and_rejects_stale_edits(
    client, edit_goal, monkeypatch,
):
    # Derived age is second-granular; freeze this test's shared wall clock so
    # full-response equality is deterministic without relaxing any assertion.
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now)
    task = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "before", "assignee": "old"},
    ).json()["task"]
    url = f"/api/plugins/kanban/tasks/{task['id']}"
    for status in ("blocked", "ready"):
        prior_version = task["version"]
        payload = {"expected_version": prior_version, "status": status}
        if edit_goal:
            payload["title"] = f"edited while {status}"
        response = client.patch(url, json=payload)
        assert response.status_code == 200, response.text
        task = response.json()["task"]
        assert task["status"] == status
        assert task["version"] == prior_version + 1 + int(edit_goal)
        if edit_goal:
            assert task["title"] == payload["title"]
        before = client.get(url).json()
        stale = client.patch(url, json={
            "expected_version": prior_version, "status": "blocked",
            "title": "must not land",
        })
        assert stale.status_code == 409
        after = client.get(url).json()
        assert after["task"] == before["task"]
        assert after["events"] == before["events"]
        assert after["runs"] == before["runs"]


def test_deferred_cleanup_skips_a_reopened_task(client, tmp_path, monkeypatch):
    workspace_root = tmp_path / "workspaces"
    workspace = workspace_root / "task"
    workspace.mkdir(parents=True)
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(workspace_root))

    with kbc.connect() as conn:
        task_id = kb.create_task(
            conn,
            title="reopened task",
            workspace_kind="scratch",
            workspace_path=str(workspace),
        )
        with kbc.composite_write_txn(conn):
            with kb.write_txn(conn):
                conn.execute("UPDATE tasks SET status = 'done' WHERE id = ?", (task_id,))
            kb._cleanup_workspace(conn, task_id)
            with kb.write_txn(conn):
                conn.execute("UPDATE tasks SET status = 'ready' WHERE id = ?", (task_id,))

    assert workspace.is_dir()

def test_reopening_parent_demotes_ready_child(client):
    """Reopening a completed parent must invalidate ready children immediately.

    The dispatcher re-checks parent completion on claim, but the dashboard
    should not keep showing a stale child as ready after an operator drags
    its parent back out of done for more work.
    """
    parent = client.post("/api/plugins/kanban/tasks", json={"title": "p"}).json()["task"]
    child = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "c", "parents": [parent["id"]]},
    ).json()["task"]
    assert child["status"] == "todo"

    r = client.patch(
        f"/api/plugins/kanban/tasks/{parent['id']}",
        json={"status": "done", "result": "done", "summary": "done"},
    )
    assert r.status_code == 200

    child_after_done = client.get(
        f"/api/plugins/kanban/tasks/{child['id']}"
    ).json()["task"]
    assert child_after_done["status"] == "ready"

    r = client.patch(
        f"/api/plugins/kanban/tasks/{parent['id']}",
        json={"status": "todo"},
    )
    assert r.status_code == 200

    child_after_reopen = client.get(
        f"/api/plugins/kanban/tasks/{child['id']}"
    ).json()["task"]
    assert child_after_reopen["status"] == "todo"

def test_reopening_parent_retracts_review_and_blocks_approval(client):
    with kbc.connect() as conn:
        parent_id = kb.create_task(conn, title="parent", assignee="planner")
        assert kb.complete_task(conn, parent_id, result="done")
        child_id = kb.create_task(
            conn,
            title="child in review",
            assignee="reviewer",
            parents=[parent_id],
        )
        grandchild_id = kb.create_task(
            conn,
            title="downstream",
            assignee="writer",
            parents=[child_id],
        )
        implementation = kb.claim_task(conn, child_id)
        assert implementation is not None
        assert kb.request_review(
            conn,
            child_id,
            summary="ready",
            expected_run_id=implementation.current_run_id,
        )
        active_review = kb.claim_review_task(conn, child_id)
        assert active_review is not None

    response = client.patch(
        f"/api/plugins/kanban/tasks/{parent_id}",
        json={"status": "ready"},
    )
    assert response.status_code == 200, response.text

    with kbc.connect() as conn:
        child = kb.get_task(conn, child_id)
        assert child is not None
        assert child.status == "todo"
        reclaimed = kb.latest_run(conn, child_id)
        assert reclaimed is not None
        assert reclaimed.outcome == "reclaimed"
        assert kb.claim_review_task(conn, child_id) is None
        assert not kb.complete_task(conn, child_id, summary="must not approve")
        grandchild = kb.get_task(conn, grandchild_id)
        assert grandchild is not None
        assert grandchild.status == "todo"

    response = client.patch(
        f"/api/plugins/kanban/tasks/{parent_id}",
        json={"status": "done", "result": "done", "summary": "done"},
    )
    assert response.status_code == 200, response.text

    with kbc.connect() as conn:
        child = kb.get_task(conn, child_id)
        assert child is not None
        assert child.status == "ready"
        assert kb.claim_review_task(conn, child_id) is None
        assert not kb.complete_task(
            conn,
            child_id,
            summary="stale approval",
            expected_run_id=active_review.current_run_id,
        )
        replacement = kb.claim_task(conn, child_id)
        assert replacement is not None
        assert replacement.current_run_id != implementation.current_run_id
        assert kb.request_review(
            conn,
            child_id,
            summary="new implementation after parent stabilized",
            expected_run_id=replacement.current_run_id,
        )
        assert kb.get_task(conn, grandchild_id).status == "todo"
        review = kb.claim_review_task(conn, child_id)
        assert review is not None
        assert review.current_run_id != active_review.current_run_id
        assert kb.complete_task(
            conn,
            child_id,
            summary="approved after parent stabilized",
            expected_run_id=review.current_run_id,
        )
        grandchild = kb.get_task(conn, grandchild_id)
        assert grandchild is not None
        assert grandchild.status == "ready"

def test_reopening_parent_recursively_retracts_done_and_running_descendants(client):
    with kbc.connect() as conn:
        parent_id = kb.create_task(conn, title="root", assignee="planner")
        assert kb.complete_task(conn, parent_id, result="done")
        child_id = kb.create_task(
            conn,
            title="accepted child",
            assignee="builder",
            parents=[parent_id],
        )
        assert kb.complete_task(conn, child_id, result="done")
        grandchild_id = kb.create_task(
            conn,
            title="running grandchild",
            assignee="writer",
            parents=[child_id],
        )
        grandchild_run = kb.claim_task(conn, grandchild_id)
        assert grandchild_run is not None

    response = client.patch(
        f"/api/plugins/kanban/tasks/{parent_id}",
        json={"status": "ready"},
    )
    assert response.status_code == 200, response.text

    with kbc.connect() as conn:
        child = kb.get_task(conn, child_id)
        grandchild = kb.get_task(conn, grandchild_id)
        assert child is not None and child.status == "todo"
        assert grandchild is not None and grandchild.status == "todo"
        assert grandchild.current_run_id is None
        assert kb.claim_task(conn, grandchild_id) is None
        reclaimed = kb.latest_run(conn, grandchild_id)
        assert reclaimed is not None
        assert reclaimed.outcome == "reclaimed"

    response = client.patch(
        f"/api/plugins/kanban/tasks/{parent_id}",
        json={"status": "done", "result": "done", "summary": "done"},
    )
    assert response.status_code == 200, response.text
    with kbc.connect() as conn:
        child = kb.get_task(conn, child_id)
        grandchild = kb.get_task(conn, grandchild_id)
        assert child is not None and child.status == "ready"
        assert grandchild is not None and grandchild.status == "todo"


def test_dashboard_blocked_same_card_review_uses_review_phase(client, tmp_path):
    repo = tmp_path / "review-repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-q")
    git("config", "user.email", "dashboard@example.invalid")
    git("config", "user.name", "Dashboard Test")
    (repo / "README").write_text("base\n", encoding="utf-8")
    git("add", "README")
    git("commit", "-qm", "base")
    head_sha = git("rev-parse", "HEAD")

    with kbc.connect() as conn:
        task_id = kb.create_task(
            conn,
            title="blocked dashboard review",
            assignee="builder",
            initial_status="blocked",
            workspace_kind="dir",
            workspace_path=str(repo),
            lifecycle_contract={
                "kind": "code",
                "review_mode": "same_card",
                "reviewer": "reviewer",
                "validation_required": False,
            },
        )
        with kb.write_txn(conn):
            implementation_run_id = kb._synthesize_ended_run(
                conn,
                task_id,
                outcome="review_requested",
                summary="ready for review",
                metadata={
                    "base_sha": head_sha,
                    "head_sha": head_sha,
                    "workspace_path": str(repo),
                },
            )
            conn.execute(
                "UPDATE tasks SET assignee = 'reviewer', candidate_run_id = ? WHERE id = ?",
                (implementation_run_id, task_id),
            )
            kb._append_event(
                conn,
                task_id,
                "blocked",
                {
                    "reason": "maintainer input required",
                    "kind": "needs_input",
                    "source_status": "review",
                },
            )

    board = client.get("/api/plugins/kanban/board").json()
    blocked_card = next(
        task
        for column in board["columns"]
        for task in column["tasks"]
        if task["id"] == task_id
    )
    assert blocked_card["status"] == "blocked"
    assert blocked_card["active_lifecycle_phase"] == "review"
    detail = client.get(f"/api/plugins/kanban/tasks/{task_id}").json()["task"]
    assert detail["active_lifecycle_phase"] == "review"

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task_id}",
        json={
            "status": "done",
            "summary": "approved after escalation",
            "verdict": "APPROVE",
        },
    )
    assert response.status_code == 200, response.text
    assert response.json()["task"]["status"] == "done"


def test_dashboard_reclaim_of_active_review_preserves_review_phase(client):
    with kbc.connect() as conn:
        task_id = kb.create_task(conn, title="active review", assignee="reviewer")
        implementation = kb.claim_task(conn, task_id)
        assert implementation is not None
        assert kb.request_review(
            conn,
            task_id,
            summary="ready",
            expected_run_id=implementation.current_run_id,
        )
        review = kb.claim_review_task(conn, task_id)
        assert review is not None

    response = client.patch(
        f"/api/plugins/kanban/tasks/{task_id}",
        json={"status": "ready"},
    )
    assert response.status_code == 200, response.text
    assert response.json()["task"]["status"] == "review"
    assert response.json()["task"]["assignee"] == "reviewer"
    with kbc.connect() as conn:
        run = kb.latest_run(conn, task_id)
        assert run is not None
        assert run.outcome == "reclaimed"
        next_review = kb.claim_review_task(conn, task_id)
        assert next_review is not None

# ---------------------------------------------------------------------------
# DELETE /tasks/:id
# ---------------------------------------------------------------------------

def test_delete_task(client):
    t = client.post("/api/plugins/kanban/tasks", json={"title": "to-delete"}).json()["task"]
    r = client.delete(f"/api/plugins/kanban/tasks/{t['id']}")
    assert r.status_code == 200
    assert r.json()["deleted"] is True
    assert r.json()["task_id"] == t["id"]

    # Gone from board
    board = client.get("/api/plugins/kanban/board").json()
    all_ids = [tt["id"] for col in board["columns"] for tt in col["tasks"]]
    assert t["id"] not in all_ids

    # Gone from detail
    r = client.get(f"/api/plugins/kanban/tasks/{t['id']}")
    assert r.status_code == 404

# ---------------------------------------------------------------------------
# Comments + Links
# ---------------------------------------------------------------------------

def test_add_comment(client):
    t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]
    r = client.post(
        f"/api/plugins/kanban/tasks/{t['id']}/comments",
        json={"body": "how's progress?", "author": "teknium"},
    )
    assert r.status_code == 200

    r = client.get(f"/api/plugins/kanban/tasks/{t['id']}")
    comments = r.json()["comments"]
    assert len(comments) == 1
    assert comments[0]["body"] == "how's progress?"
    assert comments[0]["author"] == "teknium"


def _client_with_session(session):
    """Bare harness plus a stand-in for the dashboard auth middleware: it stamps a
    verified ``request.state.session`` on every request, exactly as gated mode does,
    so attribution can be tested without an identity provider."""
    app = FastAPI()

    @app.middleware("http")
    async def _fake_auth(request, call_next):
        request.state.session = session
        return await call_next(request)

    app.include_router(_load_plugin_router(), prefix="/api/plugins/kanban")
    return TestClient(app)


@pytest.fixture
def kanban_home_env(kanban_home):
    return kanban_home


def test_comment_author_is_verified_login_not_client_claim(kanban_home_env):
    """A signed-in dashboard caller is attributed by their login, never by the
    ``author`` string the client sends (the desktop bundle sends 'desktop')."""
    from types import SimpleNamespace
    client = _client_with_session(SimpleNamespace(
        display_name="Mani", email="mani@example.com", user_id="u-1", provider="nous", issuer=""))
    t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]
    assert t["created_by"] == "Mani"
    r = client.post(
        f"/api/plugins/kanban/tasks/{t['id']}/comments",
        json={"body": "how long?", "author": "desktop"},
    )
    assert r.status_code == 200
    comments = client.get(f"/api/plugins/kanban/tasks/{t['id']}").json()["comments"]
    assert comments[0]["author"] == "Mani"


def test_deployment_token_session_keeps_the_client_name(kanban_home_env):
    """The deployment session token is a shared credential, not a person: a caller on it
    (Desktop's "Session token" connection, a script) keeps the name it sends, and a write
    naming nobody falls to the host account, never the token's provider label."""
    import getpass
    from hermes_cli.dashboard_auth.base import Session
    client = _client_with_session(Session(
        user_id="deployment-token", email="", display_name="Deployment session token",
        org_id="", provider="session-token", expires_at=0, access_token="t", refresh_token=""))
    t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]
    assert t["created_by"] == getpass.getuser()
    client.post(f"/api/plugins/kanban/tasks/{t['id']}/comments", json={"body": "a", "author": "alice"})
    client.post(f"/api/plugins/kanban/tasks/{t['id']}/comments", json={"body": "b"})
    comments = client.get(f"/api/plugins/kanban/tasks/{t['id']}").json()["comments"]
    assert [c["author"] for c in comments] == ["alice", getpass.getuser()]


def test_login_without_display_name_never_puts_an_email_in_the_comment(kanban_home_env):
    """Comments become worker task context sent to model providers, so a login with no
    display name is named by its user id, never by its email address (self-hosted OIDC
    falls back to the email for display_name, so that is reduced to its local part)."""
    from types import SimpleNamespace
    for display_name, user_id in (("", "mani"), ("mani@example.com", "sub-1")):
        client = _client_with_session(SimpleNamespace(
            display_name=display_name, email="mani@example.com", user_id=user_id,
            provider="self-hosted", issuer=""))
        t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]
        client.post(f"/api/plugins/kanban/tasks/{t['id']}/comments", json={"body": "a"})
        comments = client.get(f"/api/plugins/kanban/tasks/{t['id']}").json()["comments"]
        assert (t["created_by"], comments[0]["author"]) == ("mani", "mani")


def test_unnamed_loopback_comment_is_the_host_user_not_an_app_label(client):
    """A loopback client that names nobody (the desktop app, the dashboard bundle) gets the
    person signed in to the host, so a human's note never reads as ``dashboard``/``desktop``."""
    import getpass
    t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]
    r = client.post(f"/api/plugins/kanban/tasks/{t['id']}/comments", json={"body": "note"})
    assert r.status_code == 200
    comments = client.get(f"/api/plugins/kanban/tasks/{t['id']}").json()["comments"]
    assert comments[0]["author"] == getpass.getuser()


def test_attachment_uploader_is_verified_login(kanban_home_env):
    from types import SimpleNamespace
    client = _client_with_session(SimpleNamespace(
        display_name="Mani", email="mani@example.com", user_id="u-1", provider="nous", issuer=""))
    t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]
    r = client.post(
        f"/api/plugins/kanban/tasks/{t['id']}/attachments",
        files={"file": ("note.txt", b"hello", "text/plain")},
        data={"uploaded_by": "desktop"},
    )
    assert r.status_code == 200
    assert r.json()["attachment"]["uploaded_by"] == "Mani"

# ---------------------------------------------------------------------------
# Dispatch nudge
# ---------------------------------------------------------------------------

def test_dispatch_dry_run(client):
    client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "work", "assignee": "researcher"},
    )
    r = client.post("/api/plugins/kanban/dispatch?dry_run=true&max=4")
    assert r.status_code == 200
    body = r.json()
    # DispatchResult is serialized as a dataclass dict.
    assert isinstance(body, dict)


@pytest.mark.parametrize("caps, spawned", [
    ("max_in_progress: 1", 0), ("max_in_progress_per_profile: 1", 0), ("max_spawn: 0", 0),
    ("max_in_progress: 3", 2),  # control: free slots still dispatch
])
def test_dispatch_nudge_honours_configured_caps(client, kanban_home, caps, spawned):
    """#143222: Desktop nudges POST /dispatch (no ?max) after every board edit; with one worker
    already running, the nudge may only fill the slots the configured caps leave free."""
    (kanban_home / "config.yaml").write_text(f"kanban:\n  {caps}\n")
    with kbc.connect() as conn:
        ids = [kb.create_task(conn, title=f"t{i}", assignee="default") for i in range(4)]
        assert kb.claim_task(conn, ids[0]) is not None
    body = client.post("/api/plugins/kanban/dispatch?dry_run=true").json()
    assert len(body["spawned"]) == spawned

# ---------------------------------------------------------------------------
# Triage column (new v1 status)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Progress rollup (done children / total children)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Auto-init on first board read
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# WebSocket auth (query-param token)
# ---------------------------------------------------------------------------

def test_ws_events_rejects_when_token_required(tmp_path, monkeypatch):
    """Loopback mode: a missing or wrong ?token= must be rejected with
    policy-violation; the correct token is accepted. The kanban WS now
    delegates to web_server_chat._ws_auth_ok, so we stub that with the real
    loopback-token semantics (auth_required False → constant-time token
    compare)."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()

    # Stub web_server_chat with a loopback-mode _ws_auth_ok (auth_required False →
    # accept only the correct ?token=). Mirrors the real gate's loopback path.
    import hermes_cli
    import types

    def _fake_ws_auth_ok(ws):
        return ws.query_params.get("token", "") == "secret-xyz"

    stub = types.SimpleNamespace(
        _SESSION_TOKEN="secret-xyz",
        _ws_auth_ok=_fake_ws_auth_ok,
        _ws_request_is_allowed=lambda ws: True,
    )
    monkeypatch.setitem(sys.modules, "hermes_cli.web_server_chat", stub)
    monkeypatch.setattr(hermes_cli, "web_server_chat", stub, raising=False)

    app = FastAPI()
    app.include_router(_load_plugin_router(), prefix="/api/plugins/kanban")
    c = TestClient(app)

    # No token → policy violation close.
    from starlette.websockets import WebSocketDisconnect
    with pytest.raises(WebSocketDisconnect) as exc:
        with c.websocket_connect("/api/plugins/kanban/events"):
            pass
    assert exc.value.code == 1008

    # Wrong token → policy violation close.
    with pytest.raises(WebSocketDisconnect) as exc:
        with c.websocket_connect("/api/plugins/kanban/events?token=nope"):
            pass
    assert exc.value.code == 1008

    # Correct token → accepted (connect then close cleanly from our side).
    with c.websocket_connect(
        "/api/plugins/kanban/events?token=secret-xyz"
    ) as ws:
        assert ws is not None  # handshake succeeded

    # The bug symptom was a traceback; we don't assert on stderr because
    # capturing asyncio's internal "exception was never retrieved" logging
    # is flaky. The assertion that matters is: no CancelledError escaped.

def test_ws_events_applies_the_dashboard_host_origin_guard(kanban_home, monkeypatch):
    """The route runs ``_ws_request_is_allowed`` itself after the credential check. In the
    dashboard ``PluginApiWebSocketGate`` already refuses a foreign Origin before routing; this
    bare app has no middleware, so it pins the route's own check (defence in depth)."""
    from starlette.websockets import WebSocketDisconnect

    from hermes_cli import web_server, web_server_chat

    monkeypatch.setattr(web_server_chat, "_ws_auth_ok", lambda ws: True)
    monkeypatch.setattr(web_server.app.state, "bound_host", "127.0.0.1", raising=False)
    monkeypatch.setattr(web_server.app.state, "auth_required", False, raising=False)
    app = FastAPI()
    app.include_router(_load_plugin_router(), prefix="/api/plugins/kanban")
    c = TestClient(app)

    with pytest.raises(WebSocketDisconnect) as exc:
        with c.websocket_connect(
            "/api/plugins/kanban/events",
            headers={"host": "127.0.0.1:9119", "origin": "http://evil.example"},
        ):
            pass
    assert exc.value.code == 1008

    with c.websocket_connect(
        "/api/plugins/kanban/events",
        headers={"host": "127.0.0.1:9119", "origin": "http://127.0.0.1:9119"},
    ) as ws:
        assert ws is not None


# ---------------------------------------------------------------------------
# Bulk actions
# ---------------------------------------------------------------------------

def test_bulk_status_ready(client):
    a = client.post("/api/plugins/kanban/tasks", json={"title": "a"}).json()["task"]
    b = client.post("/api/plugins/kanban/tasks", json={"title": "b"}).json()["task"]
    c2 = client.post("/api/plugins/kanban/tasks", json={"title": "c"}).json()["task"]
    # Parent-less tasks land in "ready" already; push them to blocked first.
    for tid in (a["id"], b["id"], c2["id"]):
        client.patch(
            f"/api/plugins/kanban/tasks/{tid}",
            json={"status": "blocked", "block_reason": "wait"},
        )

    response = client.post(
        "/api/plugins/kanban/tasks/bulk",
        json={"ids": [a["id"], b["id"], c2["id"]], "status": "ready"},
    )
    assert response.status_code == 200
    results = response.json()["results"]
    assert all(item["ok"] for item in results)
    # All three are now ready.
    board = client.get("/api/plugins/kanban/board").json()
    ready = next(col for col in board["columns"] if col["name"] == "ready")
    ids = {task["id"] for task in ready["tasks"]}
    assert {a["id"], b["id"], c2["id"]}.issubset(ids)

def test_bulk_review_assignment_preserves_implementer_provenance(client):
    tasks = [
        client.post(
            "/api/plugins/kanban/tasks",
            json={"title": title, "assignee": "builder"},
        ).json()["task"]
        for title in ("review a", "review b")
    ]
    response = client.post(
        "/api/plugins/kanban/tasks/bulk",
        json={
            "ids": [task["id"] for task in tasks],
            "status": "review",
            "assignee": "reviewer",
            "summary": "ready",
        },
    )
    assert response.status_code == 200, response.text
    assert all(item["ok"] for item in response.json()["results"])
    with kbc.connect() as conn:
        for task in tasks:
            current = kb.get_task(conn, task["id"])
            assert current is not None
            assert current.status == "review"
            assert current.assignee == "reviewer"
            event = [
                item for item in kb.list_events(conn, task["id"])
                if item.kind == "review_requested"
            ][-1]
            assert event.payload is not None
            assert event.payload["implementer"] == "builder"
            assert event.payload["reviewer"] == "reviewer"

def test_bulk_status_done_forwards_completion_summary(client):
    a = client.post("/api/plugins/kanban/tasks", json={"title": "a"}).json()["task"]
    b = client.post("/api/plugins/kanban/tasks", json={"title": "b"}).json()["task"]

    r = client.post(
        "/api/plugins/kanban/tasks/bulk",
        json={
            "ids": [a["id"], b["id"]],
            "status": "done",
            "result": "DECIDED: ship it",
            "summary": "DECIDED: ship it",
            "metadata": {"source": "dashboard"},
        },
    )

    assert r.status_code == 200
    assert all(r["ok"] for r in r.json()["results"])
    conn = kbc.connect()
    try:
        for tid in (a["id"], b["id"]):
            task = kb.get_task(conn, tid)
            run = kb.latest_run(conn, tid)
            assert task.status == "done"
            assert task.result == "DECIDED: ship it"
            assert run.summary == "DECIDED: ship it"
            assert run.metadata == {"source": "dashboard"}
    finally:
        conn.close()

def _gated_child(client):
    parent = client.post("/api/plugins/kanban/tasks", json={"title": "parent"}).json()["task"]
    child = client.post(
        "/api/plugins/kanban/tasks", json={"title": "child", "parents": [parent["id"]]},
    ).json()["task"]
    return parent["id"], child["id"]

def test_patch_done_or_review_refused_by_open_parent_names_it(client):
    """A completion refused by the dependency gate must say which parent is open,
    not the generic 'not valid from current state'."""
    parent_id, child_id = _gated_child(client)
    for status in ("done", "review"):
        r = client.patch(f"/api/plugins/kanban/tasks/{child_id}", json={"status": status})
        assert r.status_code == 409, r.text
        detail = r.json()["detail"]
        assert f"{parent_id} (ready)" in detail, detail
        assert "unsatisfied parent" in detail, detail

def test_bulk_done_refused_by_open_parent_names_it(client):
    parent_id, child_id = _gated_child(client)
    r = client.post("/api/plugins/kanban/tasks/bulk", json={"ids": [child_id], "status": "done"})
    assert r.status_code == 200
    entry = r.json()["results"][0]
    assert entry["ok"] is False
    assert f"{parent_id} (ready)" in entry["error"], entry
    assert "unsatisfied parent" in entry["error"], entry

def test_bulk_status_running_rejected(client):
    """Bulk updates must match single-task PATCH: direct 'running' is invalid."""
    t = client.post("/api/plugins/kanban/tasks", json={"title": "x"}).json()["task"]

    r = client.post(
        "/api/plugins/kanban/tasks/bulk",
        json={"ids": [t["id"]], "status": "running"},
    )

    assert r.status_code == 200
    results = r.json()["results"]
    assert len(results) == 1
    assert results[0]["id"] == t["id"]
    assert results[0]["ok"] is False
    assert "running" in results[0]["error"]

    board = client.get("/api/plugins/kanban/board").json()
    statuses = {
        tt["id"]: col["name"]
        for col in board["columns"]
        for tt in col["tasks"]
    }
    assert statuses.get(t["id"]) != "running"

def test_dashboard_confirm_dispatches_expected_patch_body(client):
    """Behavioral: the PATCH body shape the bundle produces on confirm
    (status + result + summary) must be accepted by the backend without
    rejection. The backend stores ``result`` as the human-readable
    completion summary (the bundle comments confirm ``summary`` is sent
    duplicatively so the backend can store the value under its preferred
    key while the wire format remains explicit).
    This is the contract the bundle's performMoveTask relies on.
    """
    t = client.post("/api/plugins/kanban/tasks",
                    json={"title": "x"}).json()["task"]
    # Bundle's performMoveTask on confirm with a summary produces:
    #   { status, result: summary, summary: summary }
    r = client.patch(
        f"/api/plugins/kanban/tasks/{t['id']}",
        json={"status": "done", "result": "shipped", "summary": "shipped"},
    )
    assert r.status_code == 200, r.text
    body = r.json()["task"]
    assert body["status"] == "done"
    assert body.get("result") == "shipped"

def test_bulk_archive(client):
    a = client.post("/api/plugins/kanban/tasks", json={"title": "a"}).json()["task"]
    b = client.post("/api/plugins/kanban/tasks", json={"title": "b"}).json()["task"]
    r = client.post("/api/plugins/kanban/tasks/bulk",
                    json={"ids": [a["id"], b["id"]], "archive": True})
    assert r.status_code == 200
    assert all(r["ok"] for r in r.json()["results"])
    # Default board (archived hidden) — both gone.
    board = client.get("/api/plugins/kanban/board").json()
    ids = {t["id"] for col in board["columns"] for t in col["tasks"]}
    assert a["id"] not in ids
    assert b["id"] not in ids

def test_bulk_reassign(client):
    a = client.post("/api/plugins/kanban/tasks",
                    json={"title": "a", "assignee": "old"}).json()["task"]
    b = client.post("/api/plugins/kanban/tasks",
                    json={"title": "b", "assignee": "old"}).json()["task"]
    r = client.post("/api/plugins/kanban/tasks/bulk",
                    json={"ids": [a["id"], b["id"]], "assignee": "new"})
    assert r.status_code == 200
    for tid in (a["id"], b["id"]):
        t = client.get(f"/api/plugins/kanban/tasks/{tid}").json()["task"]
        assert t["assignee"] == "new"

def test_bulk_unassign_via_empty_string(client):
    a = client.post("/api/plugins/kanban/tasks",
                    json={"title": "a", "assignee": "x"}).json()["task"]
    r = client.post("/api/plugins/kanban/tasks/bulk",
                    json={"ids": [a["id"]], "assignee": ""})
    assert r.status_code == 200
    t = client.get(f"/api/plugins/kanban/tasks/{a['id']}").json()["task"]
    assert t["assignee"] is None

def test_bulk_partial_failure_doesnt_abort_siblings(client):
    """One bad id in the middle of a batch must not prevent others from
    applying."""
    a = client.post("/api/plugins/kanban/tasks", json={"title": "a"}).json()["task"]
    c2 = client.post("/api/plugins/kanban/tasks", json={"title": "c"}).json()["task"]
    r = client.post("/api/plugins/kanban/tasks/bulk",
                    json={"ids": [a["id"], "bogus-id", c2["id"]], "priority": 7})
    assert r.status_code == 200
    results = r.json()["results"]
    assert len(results) == 3
    ok_ids = {r["id"] for r in results if r["ok"]}
    assert a["id"] in ok_ids
    assert c2["id"] in ok_ids
    assert any(not r["ok"] and r["id"] == "bogus-id" for r in results)
    # Good siblings actually got the priority bump.
    for tid in (a["id"], c2["id"]):
        t = client.get(f"/api/plugins/kanban/tasks/{tid}").json()["task"]
        assert t["priority"] == 7

def test_bulk_empty_ids_400(client):
    r = client.post("/api/plugins/kanban/tasks/bulk", json={"ids": []})
    assert r.status_code == 400

# ---------------------------------------------------------------------------
# /config endpoint
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# /config endpoint
# ---------------------------------------------------------------------------

def test_config_reads_dashboard_kanban_section(tmp_path, monkeypatch, client):
    home = Path(os.environ["HERMES_HOME"])
    (home / "config.yaml").write_text(
        "dashboard:\n"
        "  kanban:\n"
        "    default_tenant: acme\n"
        "    lane_by_profile: false\n"
        "    include_archived_by_default: true\n"
        "    render_markdown: false\n"
    )
    r = client.get("/api/plugins/kanban/config")
    assert r.status_code == 200
    data = r.json()
    assert data["default_tenant"] == "acme"
    assert data["lane_by_profile"] is False
    assert data["include_archived_by_default"] is True
    assert data["render_markdown"] is False

# ---------------------------------------------------------------------------
# Runs surfacing (vulcan-artivus RFC feedback)
# ---------------------------------------------------------------------------

def test_event_dict_includes_run_id(client):
    """GET /tasks/:id returns events with run_id populated."""
    r = client.post("/api/plugins/kanban/tasks", json={"title": "e", "assignee": "worker"})
    tid = r.json()["task"]["id"]
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc
    conn = kbc.connect()
    try:
        kb.claim_task(conn, tid)
        run_id = kb.latest_run(conn, tid).id
        kb.complete_task(conn, tid, summary="wss")
    finally:
        conn.close()

    r = client.get(f"/api/plugins/kanban/tasks/{tid}")
    assert r.status_code == 200
    events = r.json()["events"]
    # Every event in the response must have a run_id key (None or int).
    for e in events:
        assert "run_id" in e, f"missing run_id in event: {e}"
    # completed event must have the actual run_id.
    comp = [e for e in events if e["kind"] == "completed"]
    assert comp[0]["run_id"] == run_id

# ---------------------------------------------------------------------------
# Per-task force-loaded skills via REST
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Dispatcher-presence warning in POST /tasks response
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# _task_dict — outer try/except fallback when task_age raises
#
# Background: kanban_db.task_age was hardened in 061a1830 to return None for
# corrupt timestamp values via _safe_int. The companion fix added a belt-and-
# suspenders try/except in plugin_api._task_dict so that *any future* exception
# from task_age (not just ValueError on '%s') still yields a usable dict
# instead of 500'ing GET /board for the entire org.
#
# kanban_db._safe_int / task_age corruption paths are covered in
# tests/hermes_cli/test_kanban_db.py. The OUTER fallback here is not, which
# means a refactor that drops the try/except would not be caught by CI. The
# tests below pin that contract.
# ---------------------------------------------------------------------------

_FALLBACK_AGE = {
    "created_age_seconds": None,
    "started_age_seconds": None,
    "time_to_complete_seconds": None,
}

# ---------------------------------------------------------------------------
# Home-channel subscription endpoints (#19534 follow-up: GUI opt-in)
# ---------------------------------------------------------------------------
#
# Dashboard surface for per-task, per-platform notification toggles. The
# backend endpoints read the live GatewayConfig, so tests set env vars
# (BOT_TOKEN + HOME_CHANNEL) to simulate a user who has run /sethome on
# telegram and discord.

@pytest.fixture
def with_home_channels(monkeypatch):
    """Simulate a user with home channels set on telegram and discord."""
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "abc:fake")
    monkeypatch.setenv("TELEGRAM_HOME_CHANNEL", "1234567")
    monkeypatch.setenv("TELEGRAM_HOME_CHANNEL_THREAD_ID", "42")
    monkeypatch.setenv("TELEGRAM_HOME_CHANNEL_NAME", "Main TG")
    monkeypatch.setenv("DISCORD_BOT_TOKEN", "disc_fake")
    monkeypatch.setenv("DISCORD_HOME_CHANNEL", "9999999")
    monkeypatch.setenv("DISCORD_HOME_CHANNEL_NAME", "Main Discord")
    # Slack has a token but NO home — should be excluded from the list.
    monkeypatch.setenv("SLACK_BOT_TOKEN", "slack_fake")

def test_home_channels_lists_only_platforms_with_home(client, with_home_channels):
    """GET /home-channels returns entries only for platforms where the
    user has set a home; untoggled-subscribed bool is false by default."""
    r = client.get("/api/plugins/kanban/home-channels")
    assert r.status_code == 200
    platforms = {h["platform"] for h in r.json()["home_channels"]}
    assert platforms == {"telegram", "discord"}, (
        f"slack has a token but no home — must not appear. got {platforms}"
    )
    for h in r.json()["home_channels"]:
        assert h["subscribed"] is False

# ---------------------------------------------------------------------------
# Recovery endpoints (reclaim + reassign) and warnings field
# ---------------------------------------------------------------------------

def test_reclaim_endpoint_releases_running_claim(client):
    """POST /tasks/<id>/reclaim drops the claim, returns ok, and emits
    a manual reclaimed event."""
    import secrets
    conn = kbc.connect()
    try:
        t = kb.create_task(conn, title="running", assignee="x")
        lock = secrets.token_hex(8)
        future = int(time.time()) + 3600
        conn.execute(
            "UPDATE tasks SET status='running', claim_lock=?, claim_expires=?, "
            "worker_pid=? WHERE id=?",
            (lock, future, 99999, t),
        )
        conn.execute(
            "INSERT INTO task_runs (task_id, status, claim_lock, claim_expires, "
            "worker_pid, started_at) VALUES (?, 'running', ?, ?, ?, ?)",
            (t, lock, future, 99999, int(time.time())),
        )
        run_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.execute("UPDATE tasks SET current_run_id=? WHERE id=?", (run_id, t))
        conn.commit()
    finally:
        conn.close()

    r = client.post(
        f"/api/plugins/kanban/tasks/{t}/reclaim",
        json={"reason": "browser recovery"},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["task_id"] == t

    # Confirm the task is back to ready.
    conn2 = kbc.connect()
    try:
        row = conn2.execute(
            "SELECT status, claim_lock FROM tasks WHERE id=?", (t,),
        ).fetchone()
        assert row["status"] == "ready"
        assert row["claim_lock"] is None
    finally:
        conn2.close()

def test_reassign_endpoint_switches_profile(client):
    """POST /tasks/<id>/reassign changes the assignee field."""
    conn = kbc.connect()
    try:
        t = kb.create_task(conn, title="task", assignee="orig")
    finally:
        conn.close()

    r = client.post(
        f"/api/plugins/kanban/tasks/{t}/reassign",
        json={"profile": "newbie", "reclaim_first": False},
    )
    assert r.status_code == 200, r.text
    assert r.json()["assignee"] == "newbie"

    conn2 = kbc.connect()
    try:
        row = conn2.execute(
            "SELECT assignee FROM tasks WHERE id=?", (t,),
        ).fetchone()
        assert row["assignee"] == "newbie"
    finally:
        conn2.close()

# ---------------------------------------------------------------------------
# Diagnostics endpoint (/api/plugins/kanban/diagnostics)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("analyze", [False, True])
def test_board_read_cost_does_not_grow_with_heartbeat_history(client, monkeypatch, analyze):
    api = sys.modules["hermes_dashboard_plugin_kanban_test"]
    with contextlib.closing(kbc.connect()) as conn:
        task = kb.create_task(conn, title="Completed card")
        kb.complete_task(conn, task, summary="Finished follow-up t_ffff00001234")

    instructions = 0
    open_board = api._board_conn

    def count_steps():
        nonlocal instructions
        instructions += 100
        return 0

    @contextlib.contextmanager
    def measured_board(board):
        with open_board(board) as (slug, conn):
            conn.set_progress_handler(count_steps, 100)
            try:
                yield slug, conn
            finally:
                conn.set_progress_handler(None, 0)

    monkeypatch.setattr(api, "_board_conn", measured_board)

    def read_card():
        nonlocal instructions
        instructions = 0
        data = client.get("/api/plugins/kanban/board").json()
        done = next(col for col in data["columns"] if col["name"] == "done")
        assert done["tasks"][0]["diagnostics"][0]["data"]["phantom_refs"] == ["t_ffff00001234"]
        return data["latest_event_id"], instructions

    tail_before, steps_before = read_card()
    with contextlib.closing(kbc.connect()) as conn:
        with kb.write_txn(conn):
            conn.executemany(
                "INSERT INTO task_events(task_id, kind, created_at) VALUES (?, 'heartbeat', 1)",
                [(task,)] * 5000,
            )
        if analyze:
            conn.execute("ANALYZE")

    tail_after, steps_after = read_card()
    assert tail_after == tail_before + 5000
    # Count SQLite VM work, independent of the machine's speed. Even one
    # instruction per historical heartbeat would exceed this margin.
    assert steps_after <= steps_before + 1000, (steps_before, steps_after)


def test_board_clears_only_warnings_that_arrived_before_an_edit(client):
    old_phantom = "t_aaaa00000001"
    new_phantom = "t_bbbb00000002"
    with contextlib.closing(kbc.connect()) as conn:
        task_id = kb.create_task(conn, title="Check completion references")
        # IDs follow insertion order even when the clock moves backwards.
        with kb.write_txn(conn):
            conn.executemany(
                "INSERT INTO task_events(task_id, kind, payload, created_at) VALUES (?, ?, ?, ?)",
                [
                    (task_id, "completion_blocked_hallucination", json.dumps({"phantom_cards": [old_phantom]}), 300),
                    (task_id, "edited", None, 200),
                    (task_id, "completion_blocked_hallucination", json.dumps({"phantom_cards": [new_phantom]}), 100),
                ],
            )

    response = client.get("/api/plugins/kanban/board")
    assert response.status_code == 200
    card = next(card for col in response.json()["columns"] for card in col["tasks"] if card["id"] == task_id)
    warnings = [d["data"]["phantom_ids"] for d in card["diagnostics"] if d["kind"] == "hallucinated_cards"]
    assert warnings == [[new_phantom]]


def test_diagnostics_endpoint_surfaces_blocked_hallucination(client):
    conn = kbc.connect()
    try:
        parent = kb.create_task(conn, title="parent", assignee="alice")
        real = kb.create_task(conn, title="real", assignee="x", created_by="alice")
        import pytest as _pytest
        with _pytest.raises(kb.HallucinatedCardsError):
            kb.complete_task(
                conn, parent, summary="phantom",
                created_cards=[real, "t_ffff00001234"],
            )
    finally:
        conn.close()

    r = client.get("/api/plugins/kanban/diagnostics")
    assert r.status_code == 200
    data = r.json()
    assert data["count"] == 1
    row = data["diagnostics"][0]
    assert row["task_id"] == parent
    assert row["diagnostics"][0]["kind"] == "hallucinated_cards"
    assert row["diagnostics"][0]["severity"] == "error"
    assert "t_ffff00001234" in row["diagnostics"][0]["data"]["phantom_ids"]

# ---------------------------------------------------------------------------
# POST /tasks/:id/specify — triage specifier endpoint
# ---------------------------------------------------------------------------

def _patch_specifier_response(monkeypatch, *, content, model="test-model"):
    """Helper: install a fake auxiliary client so the specifier endpoint
    can run without hitting any real provider."""
    from unittest.mock import MagicMock

    resp = MagicMock()
    resp.choices = [MagicMock()]
    resp.choices[0].message.content = content
    # specify_task routes through call_llm now (#35566) — mock it directly.
    fake_call = MagicMock(return_value=resp)
    monkeypatch.setattr("agent.auxiliary_client.call_llm", fake_call)
    return fake_call

def test_specify_happy_path(client, monkeypatch):
    import json as jsonlib

    # Create a triage task.
    t = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "one-liner", "triage": True},
    ).json()["task"]
    assert t["status"] == "triage"

    _patch_specifier_response(
        monkeypatch,
        content=jsonlib.dumps(
            {"title": "Polished", "body": "**Goal**\nDo the thing."}
        ),
    )

    r = client.post(
        f"/api/plugins/kanban/tasks/{t['id']}/specify",
        json={"author": "ui-tester"},
    )
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True
    assert body["task_id"] == t["id"]
    assert body["new_title"] == "Polished"

    # Task should have moved off the triage column.
    detail = client.get(f"/api/plugins/kanban/tasks/{t['id']}").json()["task"]
    assert detail["status"] in {"todo", "ready"}
    assert detail["title"] == "Polished"
    assert "**Goal**" in (detail["body"] or "")

# ---------------------------------------------------------------------------
# Aux-LLM endpoints under multiplexed hosting — profile secret scope (#123372)
# ---------------------------------------------------------------------------

def test_specify_resolves_each_profiles_key_under_multiplex(kanban_home, tmp_path, monkeypatch):
    """Specify / Decompose / Estimate reach the aux client with no agent turn, so under
    multi-profile hosting an unscoped provider-key read fails closed (``LLM error:
    UnscopedSecretError``). The plugin router is mounted the way ``_mount_plugin_api_routes``
    mounts every plugin router — behind ``_plugin_route_secret_scope`` — so the launch profile
    (A) and a ``?profile=`` request (B) each resolve their OWN key, and B never leaks into A."""
    import agent.secret_scope as ss
    from fastapi import Depends
    from hermes_cli import profiles
    from hermes_cli.web_server_dashboard import _plugin_route_secret_scope
    from tui_gateway import launch_profile_policy
    from unittest.mock import MagicMock

    (kanban_home / ".env").write_text("KANBAN_AUX_SCOPE_TEST_KEY=key-of-launch-a\n")
    profiles_root = tmp_path / "profiles"
    (profiles_root / "workerb").mkdir(parents=True)
    (profiles_root / "workerb" / ".env").write_text("KANBAN_AUX_SCOPE_TEST_KEY=key-of-worker-b\n")
    monkeypatch.setattr(profiles, "_get_default_hermes_home", lambda: kanban_home)
    monkeypatch.setattr(profiles, "_get_profiles_root", lambda: profiles_root)

    seen: list = []

    def fake_call_llm(**kwargs):
        seen.append(ss.get_secret("KANBAN_AUX_SCOPE_TEST_KEY"))
        resp = MagicMock()
        resp.choices = [MagicMock()]
        resp.choices[0].message.content = json.dumps({"title": "Polished", "body": "**Goal**\nDo it."})
        return resp

    monkeypatch.setattr("agent.auxiliary_client.call_llm", fake_call_llm)
    app = FastAPI()
    app.include_router(_load_plugin_router(), prefix="/api/plugins/kanban",
                       dependencies=[Depends(_plugin_route_secret_scope)])
    client = TestClient(app)

    def _specify(profile=None):
        params = {"profile": profile} if profile else None
        task = client.post("/api/plugins/kanban/tasks", params=params,
                           json={"title": "one-liner", "triage": True}).json()["task"]
        return client.post(f"/api/plugins/kanban/tasks/{task['id']}/specify", params=params,
                           json={"author": "ui-tester"}).json()

    was_active, snapshot = ss.is_multiplex_active(), launch_profile_policy._snapshot
    ss.set_multiplex_active(True)
    try:
        for profile in (None, "workerb", None):
            body = _specify(profile)
            assert body["ok"] is True, body
    finally:
        ss.set_multiplex_active(was_active)
        launch_profile_policy._snapshot = snapshot
    assert seen == ["key-of-launch-a", "key-of-worker-b", "key-of-launch-a"]


# ---------------------------------------------------------------------------
# Final result visibility for Done cards
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Touch drag-vs-tap threshold (#115568)
# ---------------------------------------------------------------------------



# ---------------------------------------------------------------------------
# Existing-PR continuation (#39)
#
# An unacknowledged PR URL in a comment holds the card. The dashboard surfaces
# the hold as a live diagnostic and the recovery command; the explicit CAS
# transition is the only thing that acknowledges it. Ordinary drags and edits
# must NOT acknowledge — otherwise a stray UI action authorizes duplicate work.
# ---------------------------------------------------------------------------

_PR_URL = "https://github.com/example/repo/pull/11"


def _pr_task(client, **extra):
    t = client.post(
        "/api/plugins/kanban/tasks",
        json={"title": "finish PR", "assignee": "default", **extra},
    ).json()["task"]
    r = client.post(
        f"/api/plugins/kanban/tasks/{t['id']}/comments",
        json={"body": f"Published {_PR_URL}; continue it.", "author": "worker"},
    )
    assert r.status_code == 200
    return t


def _held(client, task_id):
    """The live dispatch hold as the board projection renders it."""
    board = client.get("/api/plugins/kanban/board").json()
    for column in board["columns"]:
        for card in column["tasks"]:
            if card["id"] == task_id:
                return card.get("warnings"), card.get("diagnostics")
    return None, None


def test_board_surfaces_live_active_pr_hold_with_recovery_hint(client):
    task = _pr_task(client)
    warnings, diagnostics = _held(client, task["id"])
    assert warnings is not None
    held = [d for d in diagnostics if d["kind"] == "respawn_guarded"]
    assert len(held) == 1
    assert held[0]["severity"] == "warning"
    assert held[0]["title"] == "Dispatch held: active_pr"
    assert held[0]["data"]["reason"] == "active_pr"
    hint = [a for a in held[0]["actions"] if a["kind"] == "cli_hint"]
    recovery = [a for a in hint if "continue_existing_pr" in a["payload"]["command"]]
    assert recovery, hint
    # The drawer copies ``payload.command`` verbatim, so it must be a runnable
    # command and not the explanation with a command embedded in it.
    assert recovery[0]["payload"]["command"].startswith("hermes kanban ")
    assert f"--expected-version {task['version']}" in recovery[0]["payload"]["command"]


def test_patch_continue_existing_pr_acknowledges_and_clears_the_hold(client):
    task = _pr_task(client)
    r = client.patch(
        f"/api/plugins/kanban/tasks/{task['id']}",
        json={
            "expected_version": task["version"],
            "transition": "continue_existing_pr",
            "authorized_pr_urls": [_PR_URL],
            "reason": "User authorized repairing/reviewing the existing PR",
        },
    )
    assert r.status_code == 200, r.text
    assert r.json()["task"]["version"] == task["version"] + 1
    warnings, _diagnostics = _held(client, task["id"])
    assert warnings is None

    conn = kbc.connect()
    try:
        authorization = kb._pr_continuation(conn, task["id"])
    finally:
        conn.close()
    assert authorization is not None
    assert authorization["pr_urls"] == [_PR_URL]


def test_patch_transition_requires_explicit_cas_and_reason(client):
    task = _pr_task(client)
    url = f"/api/plugins/kanban/tasks/{task['id']}"
    body = {"transition": "continue_existing_pr", "reason": "authorized"}
    r = client.patch(url, json=body)
    assert r.status_code == 400, r.text
    r = client.patch(url, json={**body, "expected_version": task["version"], "reason": "  "})
    assert r.status_code == 400, r.text
    r = client.patch(url, json={**body, "expected_version": task["version"], "status": "ready"})
    assert r.status_code == 400, r.text
    r = client.patch(url, json={**body, "expected_version": task["version"], "transition": "no_such"})
    assert r.status_code == 400, r.text

    current = client.get(url).json()["task"]
    assert current["version"] == task["version"]
    warnings, _ = _held(client, task["id"])
    assert warnings is not None


def test_ordinary_dashboard_edits_do_not_acknowledge_pr_work(client):
    task = _pr_task(client)
    url = f"/api/plugins/kanban/tasks/{task['id']}"
    assert client.patch(url, json={"title": "renamed"}).status_code == 200
    assert client.patch(url, json={"body": "revised goal"}).status_code == 200
    # A drag is a plain status change: leaving ready drops the card out of the
    # dispatchable lane, and coming back does not acknowledge the PR.
    assert client.patch(url, json={"status": "todo"}).status_code == 200
    assert client.patch(url, json={"status": "ready"}).status_code == 200

    conn = kbc.connect()
    try:
        assert kb._pr_continuation(conn, task["id"]) is None
    finally:
        conn.close()
    warnings, _ = _held(client, task["id"])
    assert warnings is not None


def test_touch_card_tap_opens_instead_of_dragging():
    """attachTouchDrag() must not claim a stationary tap: without a movement threshold,
    every touch pointerdown called preventDefault() immediately, which suppresses the
    synthesized click TaskCard.handleClick relies on to call props.onOpen() (#115568).
    The bundle has no build step, so this runs the real function (extracted verbatim, not
    regex-matched) through a real pointerdown/move/up sequence with a minimal DOM stub —
    behavioral, not a source-text pin.
    """
    node = shutil.which("node")
    if not node:
        pytest.skip("node not available")
    bundle = Path(__file__).resolve().parents[2] / "plugins" / "kanban" / "dashboard" / "dist" / "index.js"
    probe = Path(__file__).parent / "fixtures" / "kanban_touch_drag_probe.js"
    result = subprocess.run(
        [node, str(probe), str(bundle)],
        capture_output=True, text=True, timeout=30,
        check=False,
    )
    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert "PASS" in result.stdout


# Run clock: current run start, not first-ever start
# ---------------------------------------------------------------------------


def test_board_card_exposes_current_run_start(client):
    """#99819: after a review timeout + retry, the card must expose the fresh
    run's start (not the task's first-ever start) so the run clock ticks from
    the current attempt."""
    now = int(time.time())
    first_start = now - 7200  # task first started 2h ago
    retry_start = now - 90  # retry run started 90s ago
    conn = kbc.connect()
    try:
        t = kb.create_task(conn, title="retried", assignee="x")
        lock = "lock-runclock"
        future = now + 3600
        conn.execute(
            "UPDATE tasks SET status='running', started_at=?, claim_lock=?, "
            "claim_expires=?, worker_pid=? WHERE id=?",
            (first_start, lock, future, 99999, t),
        )
        conn.execute(
            "INSERT INTO task_runs (task_id, status, claim_lock, claim_expires, "
            "worker_pid, started_at) VALUES (?, 'running', ?, ?, ?, ?)",
            (t, lock, future, 99999, retry_start),
        )
        run_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.execute("UPDATE tasks SET current_run_id=? WHERE id=?", (run_id, t))
        # A sibling task with no run at all: key present, null.
        u = kb.create_task(conn, title="unclaimed", assignee="x")
        conn.commit()
    finally:
        conn.close()

    r = client.get("/api/plugins/kanban/board")
    assert r.status_code == 200, r.text
    columns = {c["name"]: c for c in r.json()["columns"]}
    card = next(c for c in columns["running"]["tasks"] if c["id"] == t)
    assert card["started_at"] == first_start
    # Red on base: this key did not exist at all.
    assert card["current_run_started_at"] == retry_start
    todo = next(c for c in columns["ready"]["tasks"] if c["id"] == u)
    assert todo["current_run_started_at"] is None

    # The detail endpoint carries the same contract.
    detail = client.get(f"/api/plugins/kanban/tasks/{t}").json()["task"]
    assert detail["current_run_started_at"] == retry_start


def test_ws_events_for_archived_board_does_not_recreate_it(tmp_path, monkeypatch):
    """A stale dashboard tab reopens /events?board=<slug> after the operator
    archived or deleted that board. The stream must close instead of handing
    the slug to connect(), which used to resurrect an empty DB-only board
    (#43243)."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()

    import hermes_cli
    import types

    def _fake_ws_auth_ok(ws):
        return ws.query_params.get("token", "") == "secret-xyz"

    stub = types.SimpleNamespace(
        _SESSION_TOKEN="secret-xyz", _ws_auth_ok=_fake_ws_auth_ok, _ws_request_is_allowed=lambda ws: True)
    monkeypatch.setitem(sys.modules, "hermes_cli.web_server_chat", stub)
    monkeypatch.setattr(hermes_cli, "web_server_chat", stub, raising=False)

    app = FastAPI()
    app.include_router(_load_plugin_router(), prefix="/api/plugins/kanban")
    c = TestClient(app)

    from starlette.websockets import WebSocketDisconnect

    for action, board in (("archive", "gone"), ("delete", "nuked")):
        kb.create_board(board)
        kb.remove_board(board, archive=(action == "archive"))

        # Stale tab: open the event stream for the dead board. Bounded
        # receive: with the fix the handshake rejects the slug and closes
        # immediately; on an unfixed build nothing is ever sent, so the
        # receive runs on a daemon thread and must not block the suite.
        import threading

        recv: dict = {}
        ws_cm = c.websocket_connect(
            f"/api/plugins/kanban/events?token=secret-xyz&board={board}&since=0"
        )
        ws = ws_cm.__enter__()

        def _recv() -> None:
            try:
                ws.receive_json()
            except WebSocketDisconnect:
                recv["closed"] = True
            except Exception as exc:
                recv["error"] = exc

        thread = threading.Thread(target=_recv, daemon=True)
        thread.start()
        thread.join(timeout=2.0)  # unfixed build: stream stays open, times out
        received_close = bool(recv.get("closed"))
        try:
            ws.close()
        except Exception:
            pass
        try:
            ws_cm.__exit__(None, None, None)
        except Exception:
            pass

        # With the fix the stream rejects the dead slug at the handshake.
        assert received_close, (
            f"event stream stayed open for the {action}d board {board!r}"
        )
        # No DB-only stub may reappear at the original slug.
        assert not (kb.board_dir(board) / "kanban.db").exists()
        if action == "archive":
            assert kb.read_board_metadata(board)["archived"] is True
        else:
            assert board not in [b["slug"] for b in kb.list_boards(include_archived=True)]

    # A live board still streams.
    kb.create_board("alive")
    with c.websocket_connect(
        "/api/plugins/kanban/events?token=secret-xyz&board=alive"
    ) as ws:
        assert ws is not None
