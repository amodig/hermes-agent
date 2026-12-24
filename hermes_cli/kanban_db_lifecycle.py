"""Lifecycle-aware Kanban mutations and evidence writes.

This sibling owns the typed lifecycle write paths; the facade imports its public
entry points at the end of module initialization.
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable, Optional

from hermes_cli.kanban_db_lazy import _kb
from hermes_cli.kanban_db_project_link import board_project_link
from hermes_cli.kanban_lifecycle import (
    LifecycleContractError,
    LifecycleEvidenceError,
    _latest_head,
    _forceable_dependency_override,
    decode_contract,
    encode_contract,
    evaluate_dependencies,
    get_lifecycle_state,
    infer_edge_requirement,
    lifecycle_metadata,
    safe_decode_contract,
    is_required_lifecycle_edge,
    validate_edge,
)

def _ensure_lifecycle_schema(conn: sqlite3.Connection) -> None:
    """Add lifecycle columns without classifying historical rows."""
    tables = {
        row["name"]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    if "tasks" in tables:
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)")}
        if "lifecycle_contract" not in cols:
            _kb._add_column_if_missing(conn, "tasks", "lifecycle_contract", "lifecycle_contract TEXT")
        if "candidate_run_id" not in cols:
            _kb._add_column_if_missing(conn, "tasks", "candidate_run_id", "candidate_run_id INTEGER")
    if "task_links" in tables:
        cols = {row["name"] for row in conn.execute("PRAGMA table_info(task_links)")}
        if "requirement" not in cols:
            _kb._add_column_if_missing(conn, "task_links", "requirement", "requirement TEXT")
    if "tasks" in tables:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_candidate_run ON tasks(candidate_run_id)")
    if "task_links" in tables:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_links_requirement ON task_links(requirement)")

def _validate_code_role_identity(
    conn: sqlite3.Connection,
    contract: dict,
    actor: Optional[str],
    task_id: Optional[str],
    phase: Optional[str],
    review_phase: bool,
) -> None:
    """A code card's assignee must not collide with its declared review/validation roles."""
    if (
        actor
        and contract.get("review_mode") == "same_card"
        and phase != "implementation"
        and review_phase
    ):
        if actor != _kb._canonical_assignee(contract.get("reviewer")):
            raise LifecycleContractError(
                "same-card review assignee must match the declared reviewer"
            )
        return
    if not actor:
        return
    if actor == _kb._canonical_assignee(contract.get("reviewer")):
        raise LifecycleContractError("reviewer must differ from the implementation assignee")
    if task_id is None:
        return
    validation_rows = conn.execute(
        "SELECT assignee, lifecycle_contract FROM tasks "
        "WHERE lifecycle_contract IS NOT NULL"
    ).fetchall()
    for row in validation_rows:
        child_contract = safe_decode_contract(row["lifecycle_contract"])
        if (
            child_contract
            and child_contract.get("kind") == "validation"
            and child_contract.get("candidate_task_id") == task_id
            and actor == _kb._canonical_assignee(row["assignee"])
        ):
            raise LifecycleContractError(
                "validator must differ from the implementation and reviewer"
            )


def _validate_validation_role_identity(
    conn: sqlite3.Connection,
    actor: Optional[str],
    candidate_id: str,
    candidate_assignee: Optional[str],
    declared_reviewer: Optional[str],
) -> None:
    """A validation card's assignee must differ from the candidate's implementer and reviewer."""
    if not actor:
        return
    forbidden = {candidate_assignee, declared_reviewer}
    original_implementer = _kb._canonical_assignee(
        _implementation_routing(conn, candidate_id).get("implementer")
    )
    if original_implementer:
        forbidden.add(original_implementer)
    if actor in forbidden:
        raise LifecycleContractError(
            "validator must differ from the implementation and reviewer"
        )
    review_rows = conn.execute(
        "SELECT t.assignee, t.lifecycle_contract "
        "FROM task_links l JOIN tasks t ON t.id = l.child_id "
        "WHERE l.parent_id = ? ORDER BY t.id",
        (candidate_id,),
    ).fetchall()
    for row in review_rows:
        review_contract = safe_decode_contract(row["lifecycle_contract"])
        if (
            review_contract
            and review_contract.get("kind") == "review"
            and review_contract.get("candidate_task_id") == candidate_id
            and actor == _kb._canonical_assignee(row["assignee"])
        ):
            raise LifecycleContractError("validator must differ from the reviewer")

def _validate_lifecycle_role_identity(
    conn: sqlite3.Connection,
    contract: Optional[dict],
    assignee: Optional[str],
    *,
    task_id: Optional[str] = None,
    phase: Optional[str] = None,
) -> None:
    """Keep implementation, review, and validation identities independent."""
    if not contract:
        return
    actor = _kb._canonical_assignee(assignee) if assignee else None
    kind = contract.get("kind")
    task_status = None
    if task_id is not None:
        task_row = conn.execute("SELECT status FROM tasks WHERE id = ?", (task_id,)).fetchone()
        task_status = _kb._row_get(task_row, "status")
    review_phase = task_status in {"review", "done"} or (
        task_status in {"blocked", "scheduled"}
        and task_id is not None
        and _kb._resume_status_from_events(conn, task_id) == "review"
    )
    if kind == "code":
        _validate_code_role_identity(
            conn, contract, actor, task_id, phase, review_phase,
        )
        return
    if kind not in {"review", "validation"}:
        return

    candidate_id = contract.get("candidate_task_id")
    if not isinstance(candidate_id, str):
        raise LifecycleContractError("typed role card requires a classified code candidate")
    candidate = conn.execute(
        "SELECT assignee, lifecycle_contract FROM tasks WHERE id = ?",
        (candidate_id,),
    ).fetchone()
    candidate_contract = safe_decode_contract(
        _kb._row_get(candidate, "lifecycle_contract")
    ) if candidate is not None else None
    if candidate is None or not candidate_contract or candidate_contract.get("kind") != "code":
        raise LifecycleContractError("typed role card requires a classified code candidate")
    candidate_assignee = _kb._canonical_assignee(candidate["assignee"])
    declared_reviewer = _kb._canonical_assignee(candidate_contract.get("reviewer"))

    if kind == "review":
        if candidate_contract.get("review_mode") != "separate_card":
            raise LifecycleContractError(
                "review cards require a separate-card code candidate"
            )
        if not actor:
            raise LifecycleContractError(
                "review cards require an assignee matching the declared reviewer"
            )
        if actor != declared_reviewer:
            raise LifecycleContractError(
                "reviewer must match the implementation's declared reviewer"
            )
        return

    _validate_validation_role_identity(
        conn, actor, candidate_id, candidate_assignee, declared_reviewer,
    )

def _role_edge_missing(
    conn: sqlite3.Connection,
    candidate_id: Optional[str],
    lifecycle: Optional[dict],
    candidate_contract: Optional[dict],
    parents: tuple,
) -> bool:
    """Whether a typed role card is missing its required candidate edge.

    Review and same-card validation cards must list their candidate as a
    parent; separate-card validation must depend on the candidate's review.
    """
    if not candidate_id or not lifecycle:
        return False
    role_kind = lifecycle["kind"]
    candidate_is_same_card = (
        candidate_contract is not None
        and candidate_contract.get("kind") == "code"
        and candidate_contract.get("review_mode") == "same_card"
    )
    if role_kind == "review" or (role_kind == "validation" and candidate_is_same_card):
        return candidate_id not in parents
    if role_kind != "validation":
        return False
    for parent_id in parents:
        parent_row = conn.execute(
            "SELECT lifecycle_contract FROM tasks WHERE id = ?", (parent_id,),
        ).fetchone()
        parent_contract = (
            safe_decode_contract(parent_row["lifecycle_contract"])
            if parent_row else None
        )
        if (
            parent_contract
            and parent_contract.get("kind") == "review"
            and parent_contract.get("candidate_task_id") == candidate_id
        ):
            return False
    return True


def _initial_lifecycle_status(
    conn: sqlite3.Connection,
    parents: tuple,
    initial_status: str,
    triage: bool,
    tenant: Optional[str],
    lifecycle: Optional[dict],
    role_missing_candidate_edge: bool,
) -> tuple[str, Optional[str]]:
    """Resolve the creation status, forcing typed roles onto a safe lane."""
    from hermes_cli.kanban_db_graph import initial_task_state

    task_status, resolved_tenant = initial_task_state(
        conn, parents, initial_status, triage, tenant,
    )
    if task_status == "ready" and lifecycle and lifecycle.get("kind") == "review":
        task_status = "review"
    if role_missing_candidate_edge and task_status not in {"blocked", "triage"}:
        task_status = "todo"
    return task_status, resolved_tenant


def _project_worktree_defaults(
    project_obj: Any,
    project_repo: Optional[str],
    workspace_kind: Optional[str],
    task_id: str,
    title: str,
    workspace_path: Optional[str],
    branch_name: Optional[str],
) -> tuple[Optional[str], Optional[str]]:
    """Project worktree: fresh dir under the repo + deterministic branch,
    instead of the random ``wt/<id>`` worker fallback."""
    if project_obj is None or workspace_kind != "worktree":
        return workspace_path, branch_name
    if project_repo and not workspace_path:
        workspace_path = os.path.join(project_repo, ".worktrees", task_id)
    if not branch_name:
        branch_name = _kb._project_branch_name(project_obj, task_id, title)
    return workspace_path, branch_name


def _append_initial_status_events(
    conn: sqlite3.Connection,
    task_id: str,
    task_status: str,
    created_by: Optional[str],
) -> None:
    """Record why a freshly created card did not land on ``ready``."""
    if task_status == "blocked":
        _kb._append_event(
            conn, task_id, "blocked",
            {"reason": "initial_status", "status": "blocked", "actor": created_by or "user"},
        )
    elif task_status == "todo":
        blockers = evaluate_dependencies(conn, task_id)["blockers"]
        if blockers:
            _kb._append_event(
                conn, task_id, "dependency_wait",
                {"reason": "parent_not_done", "parent": blockers[0]["parent_id"]},
            )

def create_task(
    conn: sqlite3.Connection, *, title: str, body: Optional[str] = None,
    assignee: Optional[str] = None, created_by: Optional[str] = None,
    workspace_kind: Optional[str] = None, workspace_path: Optional[str] = None,
    branch_name: Optional[str] = None, tenant: Optional[str] = None, priority: int = 0,
    parents: Iterable[str] = (), triage: bool = False, idempotency_key: Optional[str] = None,
    max_runtime_seconds: Optional[int] = None, skills: Optional[Iterable[str]] = None,
    max_retries: Optional[int] = None, model_override: Optional[str] = None,
    provider_override: Optional[str] = None, reasoning_effort: Optional[str] = None,
    goal_mode: bool = False, goal_max_turns: Optional[int] = None, initial_status: str = "running",
    session_id: Optional[str] = None, board: Optional[str] = None, project_id: Optional[str] = None,
    project_source_task_id: Optional[str] = None,
    lifecycle_contract: Optional[dict] = None,
    creator_task_id: Optional[str] = None,
    completion_contract: Optional[str] = None,
) -> str:
    """Create a task (optionally under ``parents``); returns its id.

    New tasks always carry an explicit general contract when no contract is
    supplied.  Historical rows with NULL contracts are never backfilled.
    Unless explicitly opted out, inherit the board's project from its owning profile.
    """
    from hermes_cli.kanban_db_graph import inherit_creator_origin
    from hermes_cli.kanban_pr_acceptance import validate_contract

    completion_contract = validate_contract(completion_contract)
    _kb._ensure_goal_revision_schema(conn)
    lifecycle_json = encode_contract(lifecycle_contract, default_on_none=True)
    normalized_lifecycle = decode_contract(lifecycle_json)
    candidate_id = (
        normalized_lifecycle.get("candidate_task_id")
        if normalized_lifecycle and normalized_lifecycle.get("kind") in {"review", "validation"}
        else None
    )
    candidate_contract = None
    if candidate_id:
        candidate_row = conn.execute(
            "SELECT lifecycle_contract FROM tasks WHERE id = ?", (candidate_id,),
        ).fetchone()
        if not candidate_row:
            raise LifecycleContractError(f"candidate task {candidate_id} does not exist")
        candidate_contract = safe_decode_contract(candidate_row["lifecycle_contract"])
    assignee = _kb._canonical_assignee(assignee)
    _validate_lifecycle_role_identity(conn, normalized_lifecycle, assignee)
    model_override, provider_override = _kb._validate_model_override(model_override, provider_override)
    reasoning_effort = _kb.normalize_reasoning_effort(reasoning_effort)
    if not title or not title.strip():
        raise ValueError("title is required")
    if initial_status not in _kb.VALID_INITIAL_STATUSES:
        raise ValueError(f"initial_status must be one of {sorted(_kb.VALID_INITIAL_STATUSES)}")
    # Explicit scratch/project opt-outs must not inherit a board's repository.
    board_project_id, project_owner = board_project_link(_kb._board_meta_for, board)
    if project_id is None and workspace_kind != "scratch":
        project_id = board_project_id
    if workspace_kind is None:
        workspace_kind = "scratch"
    if workspace_kind not in _kb.VALID_WORKSPACE_KINDS:
        raise ValueError(
            f"workspace_kind must be one of {sorted(_kb.VALID_WORKSPACE_KINDS)}, "
            f"got {workspace_kind!r}"
        )
    if branch_name is not None:
        branch_name = str(branch_name).strip() or None
    if branch_name and workspace_kind != "worktree":
        raise ValueError("branch_name is only valid for worktree workspaces")

    project_id, project_obj, project_repo, workspace_kind = _kb._resolve_project_link(
        conn, project_id, project_source_task_id, workspace_kind, workspace_path,
        owner=project_owner if project_id and project_id == board_project_id else None,
    )
    parents = tuple(p for p in parents if p)
    role_missing_candidate_edge = _role_edge_missing(
        conn, candidate_id, normalized_lifecycle, candidate_contract, parents,
    )
    skills_list = _kb._normalize_task_skills(skills)

    # Idempotency check BEFORE the write txn (no lock held); a concurrent-create
    # race may insert twice, the next lookup stabilises on the newest.
    if idempotency_key:
        row = conn.execute(
            "SELECT id FROM tasks WHERE idempotency_key = ? "
            "AND status != 'archived' "
            "ORDER BY created_at DESC LIMIT 1", (idempotency_key,),
        ).fetchone()
        if row:
            return row["id"]

    now = int(time.time())

    # Only persistent kinds inherit the board ``default_workdir``: a scratch
    # task inheriting it would point cleanup at the user's source tree.
    if workspace_path is None and project_repo is None and workspace_kind in {"dir", "worktree"}:
        board_default = _kb._board_meta_for(board).get("default_workdir")
        if board_default:
            workspace_path = str(board_default)

    # Retry once on the extremely unlikely id collision.
    for attempt in range(2):
        task_id = _kb._new_task_id()
        try:
            # allow_nested: graph builders compose create_task under one outer
            # commit so the dispatcher never sees a half-built graph.
            with _kb.write_txn(conn, allow_nested=True):
                task_status, tenant = _initial_lifecycle_status(
                    conn, parents, initial_status, triage, tenant,
                    normalized_lifecycle, role_missing_candidate_edge,
                )
                workspace_path, branch_name = _project_worktree_defaults(
                    project_obj, project_repo, workspace_kind, task_id, title,
                    workspace_path, branch_name,
                )

                conn.execute(
                    """
                    INSERT INTO tasks (
                        id, title, body, assignee, status, priority,
                        created_by, created_at, workspace_kind, workspace_path,
                        branch_name, project_id, tenant, idempotency_key,
                        max_runtime_seconds,
                        skills, max_retries, model_override, provider_override,
                        reasoning_effort,
                        goal_mode, goal_max_turns, session_id,
                        lifecycle_contract, candidate_run_id, completion_contract
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        task_id, title.strip(), body, assignee, task_status, priority,
                        created_by, now, workspace_kind, workspace_path,
                        branch_name, project_id, tenant, idempotency_key,
                        _kb._opt_int(max_runtime_seconds),
                        json.dumps(skills_list) if skills_list is not None else None,
                        _kb._opt_int(max_retries), model_override, provider_override, reasoning_effort,
                        1 if goal_mode else 0, _kb._opt_int(goal_max_turns), session_id,
                        lifecycle_json, None, completion_contract,
                    ),
                )
                goal_author = str(created_by or os.environ.get("HERMES_PROFILE") or "system").strip() or "system"
                goal_revision_cur = conn.execute(
                    """
                    INSERT INTO task_goal_revisions
                        (task_id, version, title, body, goal_mode, author,
                         created_at, reason, prior_version)
                    VALUES (?, 1, ?, ?, ?, ?, ?, 'initial goal', NULL)
                    """,
                    (
                        task_id,
                        title.strip(),
                        body,
                        int(bool(goal_mode)),
                        goal_author,
                        now,
                    ),
                )
                goal_revision_id = int(goal_revision_cur.lastrowid or 0)
                conn.execute(
                    "UPDATE tasks SET goal_revision_id = ? WHERE id = ?",
                    (goal_revision_id, task_id),
                )
                goal_revision = {
                    "id": goal_revision_id,
                    "task_id": task_id,
                    "version": 1,
                    "title": title.strip(),
                    "body": body,
                    "goal_mode": bool(goal_mode),
                    "author": goal_author,
                    "timestamp": now,
                    "reason": "initial goal",
                    "prior_version": None,
                }
                for pid in parents:
                    requirement = infer_edge_requirement(conn, pid, task_id)
                    _kb._link(conn, pid, task_id, requirement=requirement)
                if task_status == "ready" and not _parents_satisfied(conn, task_id):
                    task_status = "todo"
                    conn.execute(
                        "UPDATE tasks SET status = 'todo' WHERE id = ?", (task_id,)
                    )
                _kb._append_event(
                    conn,
                    task_id,
                    "created",
                    {
                        "assignee": assignee,
                        "status": task_status,
                        "parents": list(parents),
                        "creator_task_id": creator_task_id,
                        "tenant": tenant,
                        "workspace_kind": workspace_kind,
                        "workspace_path": workspace_path,
                        "branch_name": branch_name,
                        "project_id": project_id,
                        "lifecycle_contract": normalized_lifecycle,
                        "skills": list(skills_list) if skills_list else None,
                        "goal_mode": bool(goal_mode) or None,
                        "model_override": model_override,
                        "provider_override": provider_override,
                        "reasoning_effort": reasoning_effort,
                        "version": 1,
                        "goal_revision": goal_revision,
                    },
                )
                _validate_lifecycle_role_identity(
                    conn, normalized_lifecycle, assignee, task_id=task_id,
                )
                _append_initial_status_events(conn, task_id, task_status, created_by)
                inherit_creator_origin(conn, task_id, creator_task_id, created_at=now)
                # ACK-edge: the originating channel hears a child BLOCK, not just the fan-in.
                _kb._inherit_notify_subs(conn, task_id, parents, created_at=now)
            return task_id
        except sqlite3.IntegrityError:
            if attempt == 1:
                raise
    raise RuntimeError("unreachable")


def bind_lifecycle_contract(
    conn: sqlite3.Connection,
    task_id: str,
    lifecycle_contract: dict,
    *,
    expected_version: int,
    reason: str,
    author: Optional[str] = None,
) -> bool:
    """Classify one historical NULL-contract task with an auditable CAS."""
    task = _kb.get_task(conn, task_id)
    if task is None:
        return False
    if task.lifecycle_contract is not None:
        raise LifecycleContractError(
            "lifecycle binding only applies to historical NULL-contract tasks"
        )
    return update_task(
        conn,
        task_id,
        expected_version=expected_version,
        reason=reason,
        lifecycle_contract=lifecycle_contract,
        author=author,
    )

def assign_task(conn: sqlite3.Connection, task_id: str, profile: Optional[str]) -> bool:
    """Assign/reassign; raises RuntimeError while the task is running under a claim."""
    profile = _kb._canonical_assignee(profile)
    with _kb.write_txn(conn):
        row = conn.execute(
            "SELECT status, claim_lock, assignee, lifecycle_contract FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        if not row:
            return False
        _validate_lifecycle_role_identity(
            conn, safe_decode_contract(_kb._row_get(row, "lifecycle_contract")), profile,
            task_id=task_id,
        )
        if row["claim_lock"] is not None and row["status"] == "running":
            raise RuntimeError(
                f"cannot reassign {task_id}: currently running (claimed). "
                "Wait for completion or reclaim the stale lock first."
            )
        if row["assignee"] != profile:
            # The failure streak is per task/profile; a new profile starts fresh.
            conn.execute(
                "UPDATE tasks SET assignee = ?, consecutive_failures = 0, "
                "last_failure_error = NULL WHERE id = ?", (profile, task_id),
            )
        else:
            conn.execute("UPDATE tasks SET assignee = ? WHERE id = ?", (profile, task_id))
        _kb._append_event(conn, task_id, "assigned", {"assignee": profile, "from": row["assignee"]})
    # Observer fires AFTER commit so subscribers see durable state.
    _kb.notify_task_updated(conn, task_id, ("assignee",))
    return True

def link_tasks(
    conn: sqlite3.Connection,
    parent_id: str,
    child_id: str,
    *,
    requirement: Optional[str] = None,
    expected_parent_version: Optional[int] = None,
    expected_child_version: Optional[int] = None,
    reason: Optional[str] = None,
    author: Optional[str] = None,
    expected_child_run_id: Optional[int] = None,
) -> bool:
    if parent_id == child_id:
        raise ValueError("a task cannot depend on itself")
    terminations: list[tuple[Optional[int], Optional[str], Any]] = []
    with _kb.write_txn(conn):
        missing = _kb._missing_task_ids(conn, [parent_id, child_id])
        if missing:
            raise ValueError(f"unknown task(s): {', '.join(missing)}")
        child = conn.execute(
            "SELECT status, current_run_id FROM tasks WHERE id = ?", (child_id,),
        ).fetchone()
        if child["status"] == "running" and (
            expected_child_run_id is None or child["current_run_id"] != expected_child_run_id
        ):
            raise ValueError(f"cannot link {parent_id} -> {child_id}: child is already running")
        if _kb._would_cycle(conn, parent_id, child_id):
            raise ValueError(f"linking {parent_id} -> {child_id} would create a cycle")
        requested = infer_edge_requirement(conn, parent_id, child_id) if requirement is None else validate_edge(
            conn, parent_id, child_id, requirement)
        existing = conn.execute(
            "SELECT requirement FROM task_links WHERE parent_id = ? AND child_id = ?",
            (parent_id, child_id),
        ).fetchone()
        if existing is not None and existing["requirement"] == requested:
            return False
        if conn.execute("SELECT status FROM tasks WHERE id = ?", (child_id,)).fetchone()["status"] == "archived":
            raise LifecycleContractError("cannot change dependencies of an archived task")
        acceptance_before = _capture_acceptance(conn, child_id, include_descendants=True)
        if existing is not None:
            current = existing["requirement"]
            if expected_parent_version is None or expected_child_version is None or not str(reason or "").strip():
                raise LifecycleContractError(
                    "rebinding an existing dependency requires both expected versions and a reason"
                )
            versions = conn.execute(
                "SELECT id, version, status, claim_lock, current_run_id FROM tasks "
                "WHERE id IN (?, ?)", (parent_id, child_id),
            ).fetchall()
            by_id = {row["id"]: row for row in versions}
            for task_id, expected_version in (
                (parent_id, expected_parent_version), (child_id, expected_child_version),
            ):
                row = by_id[task_id]
                if int(row["version"] or 1) != int(expected_version):
                    raise _kb.TaskUpdateConflict(
                        f"task {task_id} update conflict: expected version {expected_version}, "
                        f"current version {row['version']}"
                    )
                if row["status"] == "running" or row["claim_lock"] or row["current_run_id"]:
                    raise _kb.TaskUpdateConflict(f"cannot rebind edge while task {task_id} is claimed")
            conn.execute(
                "UPDATE task_links SET requirement = ? WHERE parent_id = ? AND child_id = ?",
                (requested, parent_id, child_id),
            )
            conn.execute(
                "UPDATE tasks SET version = version + 1 WHERE id IN (?, ?)",
                (parent_id, child_id),
            )
            _kb._append_event(
                conn,
                child_id,
                "link_rebound",
                {
                    "parent": parent_id,
                    "child": child_id,
                    "old_requirement": current,
                    "requirement": requested,
                    "reason": str(reason).strip(),
                    "author": str(author or os.environ.get("HERMES_PROFILE") or "orchestrator"),
                    "expected_parent_version": int(expected_parent_version),
                    "expected_child_version": int(expected_child_version),
                },
            )
        else:
            _kb._link(conn, parent_id, child_id, requirement=requested)
            _kb._append_event(
                conn, child_id, "linked",
                {"parent": parent_id, "child": child_id, "requirement": requested},
            )
            _kb._inherit_notify_subs(conn, child_id, (parent_id,))
        dependencies = evaluate_dependencies(conn, child_id)
        owned_running = child["status"] == "running"
        if not owned_running and any(blocker["parent_id"] == parent_id for blocker in dependencies["blockers"]):
            invalidation = invalidate_descendants_for_parent_reopen(
                conn, parent_id, author=_kb._update_actor(author),
                acceptance_before=acceptance_before, child_id=child_id,
            )
            terminations.extend(invalidation["terminations"])
        elif not owned_running and not dependencies["satisfied"]:
            conn.execute(
                "UPDATE tasks SET status = 'todo' WHERE id = ? AND status = 'ready'", (child_id,),
            )
        _emit_acceptance_changes(conn, acceptance_before, source_task_id=child_id)
        gated = child["status"] == "ready" and _kb._task_status(conn, child_id) == "todo"
        if gated:
            _kb._append_event(
                conn, child_id, "dependency_wait",
                {"reason": "parent_not_done", "demoted": True, "parent": parent_id},
            )
    for pid, claim_lock, started_at in terminations:
        _kb._terminate_reclaimed_worker(pid, claim_lock, started_at=started_at)
    return gated

def recompute_ready(conn: sqlite3.Connection, failure_limit: int | None = None) -> int:
    """Wake due parks, then promote ``todo``/``blocked`` tasks with satisfied
    lifecycle dependencies. Opens its own IMMEDIATE txn — call OUTSIDE any write txn.

    ``blocked`` is skipped when sticky (explicit ``kanban_block``) or when
    ``consecutive_failures`` reached the limit (else the breaker could never
    trip). Limit order matches ``_record_task_failure``: ``max_retries`` >
    ``failure_limit`` > ``DEFAULT_FAILURE_LIMIT``.

    1. The most recent block event was a worker-initiated ``kanban_block`` — those stay blocked until an
    explicit ``kanban_unblock`` (#28712).
    """
    if failure_limit is None:
        failure_limit = _kb.DEFAULT_FAILURE_LIMIT
    with _kb.write_txn(conn):
        promoted = _kb.wake_due_scheduled(conn, int(time.time()))
        todo_rows = conn.execute(
            "SELECT id, status, consecutive_failures, max_retries "
            "FROM tasks WHERE status IN ('todo', 'blocked')"
        ).fetchall()
        for row in todo_rows:
            task_id = row["id"]
            cur_status = row["status"]
            if cur_status == "blocked" and _kb._has_sticky_block(conn, task_id):
                # Explicit human-intervention block; only ``unblock_task`` may exit it.
                continue
            if _parents_satisfied(conn, task_id):
                resume_status = _kb._resume_status_from_events(conn, task_id)
                if resume_status == "ready":
                    resume_status = _kb._lifecycle_ready_status(conn, task_id)
                if cur_status == "blocked":
                    # At the breaker limit, no auto-recovery (else block ->
                    # recover -> respawn -> exhaust -> block forever). The
                    # counter is preserved so it accumulates across cycles.
                    failures = int(row["consecutive_failures"] or 0)
                    task_limit = row["max_retries"]
                    effective_limit = (
                        int(task_limit) if task_limit is not None
                        else int(failure_limit)
                    )
                    if failures >= effective_limit:
                        continue
                    conn.execute(
                        "UPDATE tasks SET status = ? "
                        "WHERE id = ? AND status = 'blocked'", (resume_status, task_id),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status = ? WHERE id = ? AND status = 'todo'",
                        (resume_status, task_id),
                    )
                _kb._append_event(
                    conn, task_id, "promoted",
                    {"status": resume_status} if resume_status != "ready" else None,
                )
                promoted += 1
    return promoted



def promote_task(
    conn: sqlite3.Connection, task_id: str, *, actor: str, reason: Optional[str] = None,
    force: bool = False, dry_run: bool = False,
) -> tuple[bool, Optional[str]]:
    """Operator promotion ``todo``/``blocked`` -> ``ready`` with an audit event.
    Refused while a parent is unfinished unless ``force``; ``dry_run`` only
    validates. Returns ``(ok, reason)``."""
    cur_status = _kb._task_status(conn, task_id)
    if cur_status is None:
        return False, f"task {task_id} not found"

    if cur_status not in ("todo", "blocked"):
        return False, (
            f"task {task_id} is {cur_status!r}; promote only applies to "
            f"'todo' or 'blocked'"
        )
    dependency = evaluate_dependencies(conn, task_id)

    if not dependency["satisfied"] and (
        not force or not _forceable_dependency_override(dependency)
    ):
        blockers = dependency.get("blockers") or []
        detail = "; ".join(
            f"{item.get('parent_id')}: {item.get('code')}" for item in blockers
        )
        return False, f"unsatisfied lifecycle dependencies: {detail or 'unknown blocker'}"

    if dry_run:
        return True, None
    promoted_status = _kb._lifecycle_ready_status(conn, task_id)

    with _kb.write_txn(conn):
        upd = conn.execute(
            "UPDATE tasks SET status = ? "
            "WHERE id = ? AND status IN ('todo', 'blocked')", (promoted_status, task_id),
        )
        if upd.rowcount != 1:
            return False, f"task {task_id} status changed during promotion"
        _kb._append_event(
            conn, task_id, "promoted_manual", {"actor": actor, "reason": reason, "forced": force},
        )

    return True, None


def unblock_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    expected_version: Optional[int] = None,
    reason: Optional[str] = None,
    author: Optional[str] = None,
) -> bool:
    """``blocked``/``scheduled`` -> its resumable phase (parent re-gated; ``review``
    when that is where it left off), closing any leaked run first.

    Every unblock advances the task version, as does blocking, so an intervening
    episode invalidates ``expected_version``. A stale version, a non-blocked
    card, or any surviving claim/run/pid refuses before a
    single write instead of reclaiming ownership this call cannot prove. Only a
    fenced call records its audit ``UNBLOCK: <reason>`` comment, and only after the
    version-fenced update has actually landed — a refusal leaves rows, events,
    comments and counters exactly as they were.
    """
    if expected_version is not None:
        if isinstance(expected_version, bool) or not isinstance(expected_version, int):
            raise ValueError("expected_version must be an integer")
        if expected_version < 1:
            raise ValueError("expected_version must be >= 1")
    now = int(time.time())
    with _kb.write_txn(conn):
        if expected_version is not None:
            row = conn.execute(
                "SELECT status, version, claim_lock, current_run_id, worker_pid "
                "FROM tasks WHERE id = ?", (task_id,),
            ).fetchone()
            if row is None or _kb._row_get(row, "status") not in ("blocked", "scheduled"):
                return False
            if int(_kb._row_get(row, "version") or 1) != expected_version:
                return False
            if any(_kb._row_get(row, field) for field in
                   ("claim_lock", "current_run_id", "worker_pid")):
                return False
        if not _unblock_park(conn, task_id, now=now, expected_version=expected_version):
            return False
        reason_note = (reason or "").strip()
        if expected_version is not None and reason_note:
            # Nested transaction (allow_nested) so the comment lands with the
            # transition it justifies, never before it.
            _kb.add_comment(
                conn, task_id, author or os.environ.get("HERMES_PROFILE") or "orchestrator",
                f"UNBLOCK: {reason_note}",
            )
        return True


def _unblock_park(
    conn: sqlite3.Connection, task_id: str, *, now: int,
    expected_version: Optional[int] = None, deadline: Optional[int] = None,
) -> bool:
    """Restore the parked lane under the manual unblock or scheduler write lock."""
    resume_status = _kb._resume_status_from_events(conn, task_id)
    _kb._reclaim_dangling_run(
        conn, task_id, statuses=("blocked", "scheduled"), now=now,
        note="invariant recovery on unblock",
    )
    landing = _landing_status_after_parents(conn, task_id)
    new_status = resume_status if landing == "ready" else landing
    # Reset the retry budget, not the block recurrence guard. Only completion
    # ends a cycle of repeatedly unblocking the same problem.
    statement = (
        "UPDATE tasks SET status = ?, current_run_id = NULL, scheduled_until = NULL, "
        "consecutive_failures = 0, last_failure_error = NULL, version = version + 1 "
        "WHERE id = ? AND status IN ('blocked', 'scheduled')"
    )
    params: list[Any] = [new_status, task_id]
    if expected_version is not None:
        statement += " AND version = ?"
        params.append(expected_version)
    if conn.execute(statement, params).rowcount != 1:
        return False
    payload = {}
    if new_status != "ready" or resume_status != "ready":
        payload.update(status=new_status, resume_status=resume_status)
    if deadline is not None:
        payload.update(reason="scheduled deadline elapsed", status=new_status, deadline=deadline)
    _kb._append_event(conn, task_id, "unblocked", payload or None)
    return True


def reopen_review_task(conn: sqlite3.Connection, task_id: str) -> bool:
    """``review`` -> ``ready``/``todo`` so the implementer re-runs on the new
    comments; restores the implementer from the ``review_requested`` event.
    Preserves ``consecutive_failures`` and the block loop counter (review is
    not a block; only :func:`complete_task` clears them)."""
    task = _kb.get_task(conn, task_id)
    if task and task.lifecycle_contract and task.lifecycle_contract.get("kind") != "general":
        raise LifecycleContractError(
            "typed lifecycle review must be completed or reworked through its declared evidence path"
        )
    now = int(time.time())
    with _kb.write_txn(conn):
        _kb._reclaim_dangling_run(
            conn, task_id, statuses=("review",), now=now,
            note="invariant recovery on review reopen",
        )
        new_status = _landing_status_after_parents(conn, task_id)
        review_event = _kb._latest_event(conn, task_id, "review_requested")
        handoff = _kb._json_dict(_kb._row_get(review_event, "payload"))
        implementer = _nonblank_str(handoff.get("implementer"))
        params: tuple[Any, ...] = (new_status, *((implementer,) if implementer else ()), task_id)
        cur = conn.execute(
            # consecutive_failures deliberately PRESERVED: review reopen is not
            # a success signal; only complete_task resets the breaker (#35072).
            "UPDATE tasks SET status = ?, current_run_id = NULL, "
            "claim_lock = NULL, claim_expires = NULL, worker_pid = NULL, worker_started_at = NULL "
            + (", assignee = ?" if implementer else "")
            + " WHERE id = ? AND status = 'review'",
            params,
        )
        if cur.rowcount != 1:
            return False
        payload: dict[str, Any] = {"status": new_status}
        if implementer:
            payload["implementer"] = implementer
        _kb._append_event(
            conn, task_id, "review_reopened", payload if payload != {"status": "ready"} else None,
        )
        return True

def invalidate_descendants_for_parent_reopen(
    conn: sqlite3.Connection, task_id: str, *, author: str,
    acceptance_before: Optional[dict[str, str]] = None,
    child_id: Optional[str] = None,
) -> dict[str, Any]:
    """Retract descendant evidence after an ancestor or dependency changes.
    Blocked and scheduled descendants retain their gate; other affected tasks return to todo.
    Every surface that reopens a done task (dashboard PATCH/drag) routes here.
    A changed dependency restricts the traversal to ``child_id`` and its
    descendants, retracting that branch without touching the parent's other children.
    Archived nodes remain unchanged and stop invalidation of that branch.

    Composes under the caller's txn (``allow_nested=True``) so the flip and the
    retractions commit atomically. Each descendant gets a
    ``descendant_invalidated`` event, the legacy ``status`` event the live feed
    renders, and a comment naming the ancestor. Running descendants are closed
    ``reclaimed`` and their workers killed strictly post-commit (audit trail
    before death) — when composed, the CALLER must drain ``terminations``
    after its own commit. ``consecutive_failures`` resets (deliberate operator
    action), the opposite of :func:`reopen_review_task`.
    A supplied acceptance snapshot belongs to the outer mutation, which emits
    it once after all source and descendant writes. Otherwise this helper
    captures the affected candidates before invalidating any descendant and
    emits their transitions in the same transaction.

    Returns ``{"invalidated": [{id, prior_status, new_status, resume_status}],
    "terminations": [(worker_pid, claim_lock, worker_started_at)]}``.
    """
    caller_owns_txn = bool(conn.in_transaction)
    now = int(time.time())
    invalidated: list[dict[str, Any]] = []
    terminations: list[tuple[Optional[int], Optional[str], Any]] = []
    cause = (
        f"dependency {task_id} -> {child_id} changed"
        if child_id is not None else f"ancestor {task_id} reopened"
    )
    reason = "dependency_changed" if child_id is not None else "ancestor_reopened"
    with _kb.write_txn(conn, allow_nested=True):
        rows = conn.execute(
            """
            WITH RECURSIVE descendants(id) AS (
                SELECT child_id FROM task_links WHERE parent_id = ?
                AND (? IS NULL OR child_id = ?)
                UNION
                SELECT l.child_id
                FROM task_links l
                JOIN descendants d ON d.id = l.parent_id
                JOIN tasks parent ON parent.id = d.id
                WHERE parent.status != 'archived'
            )
            SELECT t.id, t.status, t.current_run_id, t.worker_pid, t.claim_lock, t.worker_started_at,
                   t.assignee, t.lifecycle_contract
            FROM descendants d
            JOIN tasks t ON t.id = d.id
            ORDER BY t.id
            """,
            (task_id, child_id, child_id),
        ).fetchall()
        emit_acceptance = acceptance_before is None
        if acceptance_before is None:
            acceptance_before = _capture_acceptance(
                conn, child_id or task_id, include_descendants=True,
            )
        for row in rows:
            previous_status = row["status"]
            if previous_status not in {"ready", "review", "running", "done", "blocked", "scheduled"}:
                continue
            new_status = previous_status if previous_status in {"blocked", "scheduled"} else "todo"
            contract = safe_decode_contract(row["lifecycle_contract"])
            same_card = bool(
                contract and contract.get("kind") == "code"
                and contract.get("review_mode") == "same_card"
            )
            assignee = row["assignee"]
            if same_card and assignee == _kb._canonical_assignee(contract.get("reviewer")):
                assignee = _kb._canonical_assignee(
                    _implementation_routing(conn, row["id"]).get("implementer")
                )
                if not assignee:
                    raise LifecycleContractError("same-card invalidation requires original implementation routing")
            resume_status = "ready"
            run_id = None
            if previous_status == "review":
                resume_status = "review"
            elif previous_status in {"blocked", "scheduled"}:
                resume_status = _kb._resume_status_from_events(conn, row["id"])
            elif previous_status == "running":
                resume_status = _kb._retry_status_for_run(conn, row["id"], row["current_run_id"])
                terminations.append((row["worker_pid"], row["claim_lock"], row["worker_started_at"]))
                run_id = _kb._end_run(
                    conn, row["id"], outcome="reclaimed", status="todo",
                    summary=cause,
                )
            if same_card:
                resume_status = "ready"
            # consecutive_failures = 0: deliberate operator reset — see
            # docstring for why this diverges from reopen_review_task.
            conn.execute(
                "UPDATE tasks SET status = ?, assignee = ?, completed_at = NULL, result = NULL, "
                "claim_lock = NULL, claim_expires = NULL, worker_pid = NULL, worker_started_at = NULL, "
                "current_run_id = NULL, candidate_run_id = NULL, consecutive_failures = 0, "
                "version = version + 1 WHERE id = ?", (new_status, assignee, row["id"]),
            )
            entry = {
                "id": row["id"], "prior_status": previous_status,
                "new_status": new_status, "resume_status": resume_status,
            }
            _kb._append_event(
                conn, row["id"], "descendant_invalidated",
                {"ancestor": task_id, **{k: v for k, v in entry.items() if k != "id"}},
                run_id=run_id,
            )
            # Legacy 'status' event so existing live-feed consumers still see
            # the move without learning the new event kind.
            _kb._append_event(
                conn, row["id"], "status",
                {
                    "status": new_status, "reason": reason, "parent": task_id,
                    "previous_status": previous_status, "resume_status": resume_status,
                },
                run_id=run_id,
            )
            _kb._insert_comment(
                conn, row["id"], author, f"Invalidated: {cause}; "
                f"retracted from '{previous_status}' to '{new_status}' "
                f"(will resume via '{resume_status}').", now,
            )
            invalidated.append(entry)
        if emit_acceptance:
            _emit_acceptance_changes(conn, acceptance_before, source_task_id=task_id)
    if not caller_owns_txn:
        # Standalone: committed above, audit trail durable, safe to kill now.
        # Composed calls leave this to the caller post-commit.
        for pid, claim_lock, started_at in terminations:
            _kb._terminate_reclaimed_worker(pid, claim_lock, started_at=started_at)
    return {"invalidated": invalidated, "terminations": terminations}

def _absorb_validation_candidates(
    edges: Any,
    contracts: dict[str, Optional[dict]],
    candidate_ids: set[str],
    requested_candidate_ids: set[str],
) -> None:
    """Grow the candidate closure through ``validation_passed`` edges until stable."""
    while True:
        connected_candidates: set[str] = set()
        for edge in edges:
            parent = contracts.get(str(edge["parent_id"]))
            child = contracts.get(str(edge["child_id"]))
            if (
                parent is None
                or child is None
                or parent.get("kind") != "validation"
                or child.get("kind") != "code"
                or edge["requirement"] != "validation_passed"
            ):
                continue
            parent_candidate_id = str(parent.get("candidate_task_id") or "")
            child_candidate_id = str(edge["child_id"])
            if (
                parent_candidate_id in candidate_ids
                and child_candidate_id in requested_candidate_ids
            ):
                connected_candidates.add(child_candidate_id)
            elif (
                child_candidate_id in candidate_ids
                and parent_candidate_id in requested_candidate_ids
                and (contracts.get(parent_candidate_id) or {}).get("kind") == "code"
            ):
                connected_candidates.add(parent_candidate_id)
        new_candidates = connected_candidates - candidate_ids
        if not new_candidates:
            return
        candidate_ids.update(new_candidates)


def _connected_role_boundaries(
    conn: sqlite3.Connection,
    edges: Any,
    contracts: dict[str, Optional[dict]],
    graph: set[str],
    requested_boundaries: set[str],
    requested_candidate_ids: set[str],
    candidate_ids: set[str],
) -> tuple[set[str], set[str]]:
    """Boundary nodes still required by the typed workflow around ``graph``."""
    connected_boundaries: set[str] = set()
    connected_role_candidates: set[str] = set()
    for edge in edges:
        parent_id, child_id = str(edge["parent_id"]), str(edge["child_id"])
        if parent_id in graph:
            boundary_id = child_id
        elif child_id in graph:
            boundary_id = parent_id
        else:
            continue
        if not is_required_lifecycle_edge(conn, parent_id, child_id):
            continue
        if boundary_id in requested_boundaries:
            connected_boundaries.add(boundary_id)
            continue
        boundary = contracts.get(boundary_id) or {}
        role_candidate_id = str(boundary.get("candidate_task_id") or "")
        if (
            boundary.get("kind") in {"review", "validation"}
            and role_candidate_id in requested_candidate_ids
            and role_candidate_id not in candidate_ids
        ):
            connected_role_candidates.add(role_candidate_id)
    return connected_boundaries, connected_role_candidates

def _lifecycle_graph_ids(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    requested_task_ids: Iterable[str] = (),
) -> set[str]:
    """Return an owned typed graph and explicitly requested connected tasks."""
    seed = conn.execute(
        "SELECT lifecycle_contract FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if seed is None or seed["lifecycle_contract"] is None:
        return set()

    contracts = {
        str(row["id"]): safe_decode_contract(row["lifecycle_contract"])
        for row in conn.execute(
            "SELECT id, lifecycle_contract FROM tasks "
            "WHERE lifecycle_contract IS NOT NULL"
        )
    }
    seed_contract = contracts.get(task_id)
    if seed_contract is None:
        return set()
    if seed_contract.get("kind") == "code":
        candidate_id = task_id
    elif seed_contract.get("kind") in {"review", "validation"}:
        candidate_id = str(seed_contract.get("candidate_task_id") or "")
    else:
        return set()

    candidate = contracts.get(candidate_id)
    if candidate is None or candidate.get("kind") != "code":
        return set()

    requested_ids = {
        str(requested_task_id)
        for requested_task_id in requested_task_ids
        if str(requested_task_id).strip()
    }
    requested_candidate_ids = {
        requested_task_id
        for requested_task_id in requested_ids
        if (contracts.get(requested_task_id) or {}).get("kind") == "code"
    }
    requested_candidate_ids.add(candidate_id)

    edges = conn.execute(
        "SELECT parent_id, child_id, requirement FROM task_links"
    ).fetchall()

    candidate_ids = {candidate_id}
    boundary_ids: set[str] = set()
    while True:
        _absorb_validation_candidates(
            edges, contracts, candidate_ids, requested_candidate_ids,
        )
        graph: set[str] = set(boundary_ids)
        for candidate_id in candidate_ids:
            if (contracts.get(candidate_id) or {}).get("kind") != "code":
                continue
            graph.add(candidate_id)
            graph.update(
                node_id
                for node_id, contract in contracts.items()
                if contract
                and contract.get("kind") in {"review", "validation"}
                and str(contract.get("candidate_task_id") or "") == candidate_id
            )

        requested_boundaries = requested_ids - graph
        connected_boundaries, connected_role_candidates = _connected_role_boundaries(
            conn, edges, contracts, graph, requested_boundaries,
            requested_candidate_ids, candidate_ids,
        )
        if not connected_boundaries and not connected_role_candidates:
            break
        boundary_ids.update(connected_boundaries)
        candidate_ids.update(connected_role_candidates)
    return graph if len(graph) > 1 else set()


def _requested_lifecycle_graph_ids(
    conn: sqlite3.Connection,
    task_id: str,
    requested_task_ids: Iterable[str],
) -> set[str]:
    requested_ids = tuple(requested_task_ids)
    graph_ids = _lifecycle_graph_ids(
        conn, task_id, requested_task_ids=requested_ids,
    )
    if len(graph_ids) > 1:
        return graph_ids
    for requested_id in requested_ids:
        if str(requested_id) == task_id:
            continue
        candidate_graph = _lifecycle_graph_ids(
            conn, str(requested_id), requested_task_ids=requested_ids,
        )
        if task_id in candidate_graph:
            return candidate_graph
    return graph_ids


def _delete_archived_lifecycle_graph(
    conn: sqlite3.Connection, graph_ids: set[str],
) -> None:
    """Delete one fully archived typed graph inside the caller's transaction."""
    ordered_ids = sorted(graph_ids)
    placeholders = ", ".join("?" for _ in ordered_ids)
    rows = conn.execute(
        f"SELECT id, status FROM tasks WHERE id IN ({placeholders})",
        tuple(ordered_ids),
    ).fetchall()
    if len(rows) != len(ordered_ids):
        raise LifecycleContractError("cannot purge lifecycle graph with a missing task")
    unarchived = sorted(row["id"] for row in rows if row["status"] != "archived")
    if unarchived:
        raise LifecycleContractError(
            "cannot purge lifecycle graph until every task is archived "
            f"({', '.join(unarchived)})"
        )

    required_boundary: set[str] = set()
    for edge in conn.execute(
        f"SELECT parent_id, child_id FROM task_links "
        f"WHERE parent_id IN ({placeholders}) OR child_id IN ({placeholders})",
        tuple(ordered_ids) * 2,
    ):
        parent_id, child_id = str(edge["parent_id"]), str(edge["child_id"])
        if parent_id in graph_ids and child_id in graph_ids:
            continue
        if is_required_lifecycle_edge(conn, parent_id, child_id):
            required_boundary.add(f"{parent_id}->{child_id}")
    if required_boundary:
        raise LifecycleContractError(
            "cannot purge lifecycle graph with required external edges "
            f"({', '.join(sorted(required_boundary))})"
        )

    for node_id in ordered_ids:
        _kb._delete_task_relations(conn, node_id)
    deleted = conn.execute(
        f"DELETE FROM tasks WHERE id IN ({placeholders})",
        tuple(ordered_ids),
    )
    if deleted.rowcount != len(ordered_ids):
        raise LifecycleContractError("lifecycle graph purge deleted an unexpected task set")


def _assert_no_lifecycle_role_references(
    conn: sqlite3.Connection, task_id: str,
) -> None:
    role_ids: list[str] = []
    for row in conn.execute(
        "SELECT id, lifecycle_contract FROM tasks "
        "WHERE id != ? AND lifecycle_contract IS NOT NULL",
        (task_id,),
    ):
        contract = safe_decode_contract(row["lifecycle_contract"])
        if (
            contract
            and contract.get("kind") in {"review", "validation"}
            and contract.get("candidate_task_id") == task_id
        ):
            role_ids.append(str(row["id"]))
    required_children = [
        str(row["child_id"])
        for row in conn.execute(
            "SELECT child_id FROM task_links WHERE parent_id = ?", (task_id,),
        )
        if is_required_lifecycle_edge(conn, task_id, str(row["child_id"]))
    ]
    required_parents = [
        str(row["parent_id"])
        for row in conn.execute(
            "SELECT parent_id FROM task_links WHERE child_id = ?", (task_id,)
        )
        if is_required_lifecycle_edge(conn, str(row["parent_id"]), task_id)
    ]
    if required_parents:
        raise LifecycleContractError(
            f"cannot delete lifecycle task {task_id}: required parent task(s) still "
            f"reference it ({', '.join(sorted(set(required_parents)))})"
        )
    if required_children:
        raise LifecycleContractError(
            f"cannot delete lifecycle task {task_id}: required child role card(s) still "
            f"reference it ({', '.join(sorted(set(required_children)))})"
        )
    if role_ids:
        raise LifecycleContractError(
            f"cannot delete candidate task {task_id}: lifecycle role card(s) still reference it "
            f"({', '.join(sorted(role_ids))})"
        )


def delete_archived_lifecycle_graph(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    requested_task_ids: Iterable[str] = (),
) -> bool:
    """Atomically purge a typed graph plus explicitly requested connected candidates."""
    with _kb.write_txn(conn):
        if _kb._task_status(conn, task_id) != "archived":
            return False
        graph_ids = _requested_lifecycle_graph_ids(
            conn, task_id, requested_task_ids,
        )
        if len(graph_ids) <= 1:
            return False
        _delete_archived_lifecycle_graph(conn, graph_ids)
        return True


def delete_archived_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    requested_task_ids: Iterable[str] = (),
) -> bool:
    """Purge an archived task or its graph plus explicitly requested candidates."""
    with _kb.write_txn(conn):
        if _kb._task_status(conn, task_id) != "archived":
            return False
        graph_ids = _requested_lifecycle_graph_ids(
            conn, task_id, requested_task_ids,
        )
        if len(graph_ids) > 1:
            _delete_archived_lifecycle_graph(conn, graph_ids)
            return True
        _assert_no_lifecycle_role_references(conn, task_id)

        _kb._delete_task_relations(conn, task_id)
        cur = conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        return cur.rowcount == 1

def delete_task(conn: sqlite3.Connection, task_id: str) -> bool:
    """Hard-delete a task and its related rows in one txn; False when not found."""
    with _kb.write_txn(conn):
        if not conn.execute("SELECT 1 FROM tasks WHERE id = ?", (task_id,)).fetchone():
            return False
        _assert_no_lifecycle_role_references(conn, task_id)
        cur = conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        if cur.rowcount != 1:
            return False
        _kb._delete_task_relations(conn, task_id)
    recompute_ready(conn)
    return True

def build_worker_context(conn: sqlite3.Connection, task_id: str) -> str:
    """Everything a worker should read about its task: header, body,
    attachments, prior attempts, done-parent handoffs, the assignee's recent
    work, comments. Lists are tail-capped and fields char-capped
    (``_CTX_MAX_*``) so the prompt stays bounded on pathological boards."""
    task = _kb.get_task(conn, task_id)
    if not task:
        raise ValueError(f"unknown task {task_id}")
    # One clock reading so every relative age in this rendering agrees.
    now = int(time.time())
    lines: list[str] = []
    effective_goal = _kb.get_effective_goal(conn, task_id)
    lifecycle = get_lifecycle_state(conn, task_id)
    dependency = evaluate_dependencies(conn, task_id)
    routing_task_id = (
        lifecycle.get("candidate_task_id")
        if task.lifecycle_contract
        and task.lifecycle_contract.get("kind") in {"review", "validation"}
        else task_id
    )
    snapshot = {
        "contract": task.lifecycle_contract,
        "state": lifecycle,
        "dependencies": dependency,
        "routing": _implementation_routing(conn, str(routing_task_id)),
    }
    # Claim-bound provenance, never freshly inferred authority: a running card
    # renders the authorization its current run consumed, so context matches the
    # identity the claim was accepted under.
    continuation = None
    if task.current_run_id:
        run = _kb.get_run(conn, int(task.current_run_id))
        metadata = run.metadata if run is not None else None
        if isinstance(metadata, dict) and isinstance(metadata.get("pr_continuation"), dict):
            continuation = metadata["pr_continuation"]
    if continuation:
        snapshot["pr_continuation"] = continuation
    lines.append("## Lifecycle snapshot (read before prose)")
    lines.append("```json")
    lines.append(json.dumps(snapshot, ensure_ascii=False, sort_keys=True))
    lines.append("```")
    lines.append("")
    if continuation:
        urls = ", ".join(continuation.get("pr_urls") or []) or "(see recorded comment)"
        lines.append(
            "## Existing PR — continue, do not replace\n"
            f"PRs already authorized by the operator for this task: {urls}. Continue work on "
            "them; do NOT open a replacement PR. Publication/merge approvals and exact-head "
            "acceptance gates are unchanged."
        )
        lines.append("")
    from hermes_cli import kanban_db_context as context

    context._ctx_attachments(lines, _kb.list_attachments(conn, task_id))
    context._ctx_prior_attempts(lines, conn, task_id, now)
    context._ctx_header(lines, task, effective_goal=effective_goal)
    context._ctx_parent_results(lines, conn, task_id, now)
    context._ctx_role_history(lines, conn, task, now)
    context._ctx_comments(lines, _kb.list_comments(conn, task_id), now)
    return "\n".join(lines).rstrip() + "\n"
from hermes_cli.kanban_db_lifecycle_claims import (
    _CLAIM_EXECUTION_FIELDS,
    _claim_and_open_run,
    _claim_execution_snapshot,
    _claim_rejected_for_snapshot,
    _claim_snapshot_matches,
    _landing_status_after_parents,
    _parents_satisfied,
    _runtime_claim_metadata,
    claim_review_task,
    claim_task,
    release_stale_claims,
)
from hermes_cli.kanban_db_lifecycle_evidence import (
    _capture_acceptance,
    _completion_contract_snapshot,
    _emit_acceptance_changes,
    _handoff_children,
    _implementation_routing,
    _latest_lifecycle_run_id,
    _lifecycle_observed_tasks,
    _parent_handoff_context,
    _parent_handoff_start_error,
    _prepare_completion_handoff,
    _record_parent_handoff_start_error,
    _stamp_lifecycle_metadata,
)
from hermes_cli.kanban_db_lifecycle_rework import (
    _nonblank_str,
    _prior_reviewer,
    _rework_fingerprint,
    _typed_rework_graph,
    request_changes,
    rework_review_graph,
    supersede_candidate,
)
from hermes_cli.kanban_db_lifecycle_completion import (
    ArtifactPreservationError,
    _completed_event_payload,
    _copy_capped,
    _flag_phantom_prose_refs,
    _gate_created_cards,
    _insert_completion_attachment,
    _merge_completion_prose_artifacts,
    _persist_scratch_completion_artifacts,
    _stage_completion_artifacts,
    _unique_attachment_path,
    complete_task,
    edit_completed_task_result,
    handoff_evidence,
    handoff_phase,
    request_review,
)

from hermes_cli.kanban_db_lifecycle_update import update_task
