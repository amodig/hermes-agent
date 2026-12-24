"""Kanban lifecycle evidence, handoff, and acceptance helpers."""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Optional

from hermes_cli.kanban_db_lazy import _kb
from hermes_cli.kanban_lifecycle import (
    LIFECYCLE_SCHEMA_VERSION,
    LifecycleEvidenceError,
    _latest_head,
    get_lifecycle_state,
    lifecycle_metadata,
    safe_decode_contract,
)

def _latest_lifecycle_run_id(
    conn: sqlite3.Connection, task_id: str, phase: str,
) -> Optional[int]:
    pointer = conn.execute(
        "SELECT candidate_run_id FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if pointer is not None and pointer["candidate_run_id"] is not None:
        run_id = int(pointer["candidate_run_id"])
        row = conn.execute(
            "SELECT metadata FROM task_runs WHERE id = ? AND task_id = ?",
            (run_id, task_id),
        ).fetchone()
        lifecycle = _kb._json_dict(_kb._row_get(row, "metadata")).get("lifecycle")
        if isinstance(lifecycle, dict) and lifecycle.get("phase") == phase:
            return run_id
        return None
    return None

def _pending_candidate_supersession(
    conn: sqlite3.Connection, task_id: str,
) -> Optional[dict[str, Any]]:
    event = conn.execute(
        "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = 'candidate_superseded' "
        "ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    if event is None:
        return None
    payload = _kb._json_dict(event["payload"])
    provenance = {
        "supersession_event_id": event["id"],
        "superseded_candidate_run_id": payload.get("superseded_candidate_run_id"),
        "superseded_head_sha": payload.get("superseded_head_sha"),
        "replacement_head_sha": payload.get("replacement_head_sha"),
    }
    old_run_id = provenance["superseded_candidate_run_id"]
    if (
        isinstance(old_run_id, bool) or not isinstance(old_run_id, int) or old_run_id < 1
        or any(
            not isinstance(provenance[key], str) or not provenance[key].strip()
            for key in ("superseded_head_sha", "replacement_head_sha")
        )
    ):
        raise LifecycleEvidenceError("candidate supersession provenance is malformed")
    # Only a coherent, successful implementation run AND its immutable handoff
    # consume recovery. An attempted run or an arbitrary review event cannot.
    handoffs = conn.execute(
        "SELECT e.payload, e.run_id, r.metadata FROM task_events e "
        "JOIN task_runs r ON r.id = e.run_id AND r.task_id = e.task_id "
        "WHERE e.task_id = ? AND e.id > ? AND e.kind IN ('completed', 'review_requested') "
        "AND r.ended_at IS NOT NULL AND r.outcome = e.kind "
        "AND r.status != 'running' ORDER BY e.id",
        (task_id, event["id"]),
    ).fetchall()
    for handoff in handoffs:
        metadata = _kb._json_dict(handoff["metadata"])
        lifecycle = metadata.get("lifecycle")
        event_payload = _kb._json_dict(handoff["payload"])
        if (
            isinstance(lifecycle, dict)
            and type(lifecycle.get("schema")) is int
            and lifecycle.get("schema") == LIFECYCLE_SCHEMA_VERSION
            and lifecycle.get("phase") == "implementation"
            and lifecycle.get("candidate_task_id") == task_id
            and lifecycle.get("candidate_run_id") == handoff["run_id"]
            and handoff["run_id"] > old_run_id
            and "verdict" in lifecycle and lifecycle["verdict"] is None
            and isinstance(lifecycle.get("head_sha"), str)
            and bool(lifecycle["head_sha"].strip())
            and lifecycle["head_sha"] != provenance["superseded_head_sha"]
            and isinstance(lifecycle.get("goal_revision_ids"), dict)
            and task_id in lifecycle["goal_revision_ids"]
            and "task_goal_revision_id" in lifecycle
            and lifecycle["goal_revision_ids"][task_id] == lifecycle.get("task_goal_revision_id")
            and event_payload.get("lifecycle") == lifecycle
            and metadata.get("candidate_supersession") == provenance
            and event_payload.get("candidate_supersession") == provenance
        ):
            return None
    return provenance


def _retain_review_candidate(conn: sqlite3.Connection, claimed: Any,
                             candidate_id: str, review: dict) -> None:
    """Persist the already-retained grant pair before releasing its worker."""
    with _kb.write_txn(conn):
        row = conn.execute(
            "SELECT r.metadata FROM task_runs r JOIN tasks t ON t.current_run_id = r.id "
            "WHERE t.id = ? AND r.task_id = t.id AND r.id = ? "
            "AND t.claim_lock = ? AND r.status = 'running' AND r.ended_at IS NULL",
            (claimed.id, claimed.current_run_id, claimed.claim_lock),
        ).fetchone()
        if row is None:
            raise LifecycleEvidenceError("review claim changed before its grant")
        candidate = _kb.get_task(conn, candidate_id)
        candidate_run_id = candidate.candidate_run_id if candidate else None
        handoff = (
            _kb.handoff_for_run(conn, candidate_id, candidate_run_id)
            if candidate_run_id is not None else {}
        )
        base, head = (str(handoff.get(key) or "").strip() for key in ("base_sha", "head_sha"))
        if not base or not head or (base, head) != (review.get("base"), review.get("head")):
            raise LifecycleEvidenceError(
                f"run {claimed.current_run_id} execution grant range "
                f"{review.get('base') or '<missing>'}..{review.get('head') or '<missing>'} "
                f"differs from accepted candidate {base or '<missing>'}..{head or '<missing>'}")
        metadata = _kb._json_dict(row["metadata"])
        metadata["review_candidate"] = {
            "task_id": candidate_id, "run_id": candidate_run_id,
            "base": review["base"], "head": review["head"],
        }
        conn.execute(
            "UPDATE task_runs SET metadata = ? WHERE id = ?",
            (_kb._json_or_null(metadata), claimed.current_run_id),
        )


def _stamp_lifecycle_metadata(
    conn: sqlite3.Connection,
    task_id: str,
    metadata: Optional[dict],
    *,
    phase: str,
    run_id: Optional[int],
    verdict: Optional[str],
) -> Optional[dict]:
    """Build typed evidence from the task/run snapshot being committed."""
    task = _kb.get_task(conn, task_id)
    contract = task.lifecycle_contract if task else None
    if not contract:
        if verdict is not None:
            raise LifecycleEvidenceError("unclassified tasks cannot record typed verdicts")
        return metadata
    updated = dict(metadata) if isinstance(metadata, dict) else {}
    candidate_task_id = (
        task_id
        if phase == "implementation"
        or (
            phase == "review"
            and contract.get("kind") == "code"
            and contract.get("review_mode") == "same_card"
        )
        else contract.get("candidate_task_id")
    )
    if not candidate_task_id:
        raise LifecycleEvidenceError("typed lifecycle evidence requires a candidate task")
    candidate_task_id = str(candidate_task_id)
    supplied_head = (
        updated.get("head_sha")
        or updated.get("reviewed_head_sha")
        or _kb._handoff_fields(updated).get("head_sha")
    )
    if phase == "implementation":
        candidate_run_id = run_id
        candidate = _kb.get_task(conn, candidate_task_id)
        current_head = (
            _kb.bound_handoff(conn, candidate_task_id).get("head_sha")
            if candidate is not None and candidate.candidate_run_id is not None
            else _latest_head(conn, candidate_task_id)
        )
    else:
        # A restored legacy handoff may have no lifecycle envelope. Its binding,
        # not this review/validation execution, identifies the implementation run.
        candidate_run = conn.execute(
            "SELECT r.id, r.metadata FROM tasks t JOIN task_runs r "
            "ON r.id = t.candidate_run_id AND r.task_id = t.id "
            "WHERE t.id = ? AND r.status != 'running' "
            "AND r.outcome IN ('completed', 'review_requested')",
            (candidate_task_id,),
        ).fetchone()
        candidate_run_id = candidate_run["id"] if candidate_run is not None else None
        handoff = (
            _kb.handoff_for_run(conn, candidate_task_id, candidate_run_id)
            if candidate_run_id is not None else {}
        )
        review_run = conn.execute(
            "SELECT metadata FROM task_runs WHERE id = ? AND task_id = ?", (run_id, task_id),
        ).fetchone()
        retained = _kb._json_dict(_kb._row_get(review_run, "metadata")).get("review_candidate")
        if retained is not None:
            current = {
                "task_id": candidate_task_id, "run_id": candidate_run_id,
                "base": str(handoff.get("base_sha") or "").strip(),
                "head": str(handoff.get("head_sha") or "").strip(),
            }
            if not isinstance(retained, dict):
                raise LifecycleEvidenceError("review run has malformed retained candidate evidence")
            if retained != current:
                raise LifecycleEvidenceError(
                    f"run {run_id} granted candidate run {retained.get('run_id')} range "
                    f"{retained.get('base') or '<missing>'}..{retained.get('head') or '<missing>'} "
                    f"differs from current candidate run {candidate_run_id} range "
                    f"{current['base'] or '<missing>'}..{current['head'] or '<missing>'}")
            updated["review_candidate"] = retained
        candidate_lifecycle = _kb._json_dict(
            _kb._row_get(candidate_run, "metadata")).get("lifecycle")
        if candidate_run is None or (
            isinstance(candidate_lifecycle, dict)
            and candidate_lifecycle.get("phase", "implementation") != "implementation"
        ):
            raise LifecycleEvidenceError("lifecycle evidence requires a bound implementation handoff")
        current_head = handoff.get("head_sha")
        if not current_head:
            raise LifecycleEvidenceError("bound implementation handoff requires an immutable head_sha")
    if candidate_run_id is None:
        raise LifecycleEvidenceError("lifecycle evidence requires a candidate run id")
    if phase == "implementation":
        prior_rework = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id = ? "
            "AND kind IN ('review_rework_requested', 'changes_requested') "
            "ORDER BY id DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        prior_payload = _kb._json_dict(_kb._row_get(prior_rework, "payload"))
        prior_lifecycle = prior_payload.get("lifecycle")
        if not isinstance(prior_lifecycle, dict):
            prior_lifecycle = {}
        rejected_head = (
            prior_payload.get("rejected_head_sha")
            or prior_lifecycle.get("head_sha")
        )
        if rejected_head and (supplied_head or current_head) == rejected_head:
            raise LifecycleEvidenceError("rework requires a new implementation head")
        supersession = _pending_candidate_supersession(conn, task_id)
        if supersession is not None:
            path = Path(str(updated.get("workspace_path") or task.workspace_path or "")).expanduser()
            resolved_head = _kb._resolve_commit(path, supplied_head)
            replacement = _kb._resolve_commit(path, supersession["replacement_head_sha"])
            superseded = _kb._resolve_commit(path, supersession["superseded_head_sha"])
            if (
                not resolved_head or not replacement or not superseded
                or resolved_head == superseded
                or not _kb._is_ancestor(path, replacement, resolved_head)
            ):
                raise LifecycleEvidenceError(
                    "superseded candidate handoff must retain the replacement head as an ancestor"
                )
            existing_supersession = updated.get("candidate_supersession")
            if existing_supersession is not None and existing_supersession != supersession:
                raise LifecycleEvidenceError("candidate supersession provenance conflicts with recovery")
            updated["candidate_supersession"] = supersession
        else:
            updated.pop("candidate_supersession", None)
    if phase != "implementation" and current_head and supplied_head and supplied_head != current_head:
        raise LifecycleEvidenceError("lifecycle evidence head_sha does not match the candidate head")
    head_sha = supplied_head or current_head
    envelope = lifecycle_metadata(
        conn,
        task_id,
        phase=phase,
        run_id=candidate_run_id,
        verdict=verdict,
        candidate_task_id=candidate_task_id,
        head_sha=head_sha,
    )
    existing = updated.get("lifecycle")
    if existing is not None and existing != envelope:
        raise LifecycleEvidenceError("lifecycle evidence conflicts with the current candidate snapshot")
    updated["lifecycle"] = envelope
    return updated

def _implementation_routing(conn: sqlite3.Connection, task_id: str) -> dict[str, Any]:
    review_event = _kb._latest_event(conn, task_id, "review_requested")
    review_payload = _kb._json_dict(_kb._row_get(review_event, "payload"))
    review_implementer = review_payload.get("implementer")
    if not isinstance(review_implementer, str) or not review_implementer.strip():
        review_implementer = None

    rows = conn.execute(
        "SELECT metadata FROM task_runs WHERE task_id = ? ORDER BY id DESC",
        (task_id,),
    ).fetchall()
    fallback: dict[str, Any] = {}
    for row in rows:
        routing = _kb._json_dict(row["metadata"]).get("lifecycle_routing")
        if not isinstance(routing, dict):
            continue
        if not fallback:
            fallback = routing
        if review_implementer is not None:
            if routing.get("implementer"):
                return {**routing, "implementer": review_implementer}
            continue
        if routing.get("implementer"):
            return routing

    if review_implementer is not None:
        return {**fallback, "implementer": review_implementer}
    return fallback

def _lifecycle_observed_tasks(conn: sqlite3.Connection, task_id: str) -> tuple[str, ...]:
    task = _kb.get_task(conn, task_id)
    if task is None or not task.lifecycle_contract:
        return ()
    contract = task.lifecycle_contract
    if contract.get("kind") == "code":
        return (task_id,)
    candidate = contract.get("candidate_task_id")
    return (str(candidate),) if candidate else ()

def _capture_acceptance(
    conn: sqlite3.Connection, task_id: str, *, include_descendants: bool = False,
) -> dict[str, str]:
    task_ids = (
        (
            row["id"]
            for row in conn.execute(
                """
                WITH RECURSIVE affected(id) AS (
                    SELECT ?
                    UNION
                    SELECT l.child_id FROM task_links l
                    JOIN affected a ON a.id = l.parent_id
                )
                SELECT id FROM affected ORDER BY id
                """,
                (task_id,),
            ).fetchall()
        )
        if include_descendants
        else (task_id,)
    )
    observed_ids = dict.fromkeys(
        observed_id
        for affected_id in task_ids
        for observed_id in _lifecycle_observed_tasks(conn, affected_id)
    )
    return {
        observed_id: get_lifecycle_state(conn, observed_id).get("acceptance", "unclassified")
        for observed_id in observed_ids
    }

def _emit_acceptance_changes(
    conn: sqlite3.Connection,
    before: dict[str, str],
    *,
    source_task_id: Optional[str] = None,
) -> list[str]:
    """Append acceptance transitions inside the caller's lifecycle txn."""
    if not conn.in_transaction:
        raise RuntimeError("acceptance emission requires the lifecycle write transaction")
    if not before:
        return []
    changes: list[tuple[str, str, str, str, Any]] = []
    for task_id, old in before.items():
        projection = get_lifecycle_state(conn, task_id)
        new = projection.get("acceptance", "unclassified")
        if new == old:
            continue
        phase = (
            "validation"
            if projection.get("validation_verdict") is not None
            else "review"
            if projection.get("review_verdict") is not None
            else "implementation"
        )
        result = (
            projection.get("validation_verdict")
            or projection.get("review_verdict")
            or projection.get("execution_outcome")
        )
        changes.append((task_id, old, new, phase, result))
    for task_id, old, new, phase, result in changes:
        _kb._append_event(
            conn,
            task_id,
            "acceptance_changed",
            {
                "old": old,
                "new": new,
                "phase": phase,
                "result": result,
                "source_task_id": source_task_id,
            },
        )
    return [task_id for task_id, _old, new, _phase, _result in changes if new == "accepted"]

def _handoff_children(conn: sqlite3.Connection, task_id: str) -> list[tuple[str, str]]:
    rows = conn.execute(
        "SELECT t.id, t.assignee, t.lifecycle_contract "
        "FROM task_links l JOIN tasks t ON t.id = l.child_id "
        "WHERE l.parent_id = ? ORDER BY t.id",
        (task_id,),
    ).fetchall()
    children: list[tuple[str, str]] = []
    for row in rows:
        contract = safe_decode_contract(row["lifecycle_contract"])
        if contract and contract.get("kind") in {"review", "validation"}:
            children.append((row["id"], contract["kind"]))
            continue
        assignee = str(row["assignee"] or "").strip().casefold()
        if assignee in _kb.HANDOFF_CHILD_ASSIGNEES:
            children.append((row["id"], assignee))
    return children

def _completion_contract_snapshot(
    conn: sqlite3.Connection,
    task_id: str,
) -> tuple[Optional[int], Optional[int], tuple[tuple[str, str], ...]]:
    goal = _kb.get_effective_goal(conn, task_id)
    return (
        int(goal["id"]) if goal and goal.get("id") is not None else None,
        int(goal.get("version", 1)) if goal else None,
        tuple(_handoff_children(conn, task_id)),
    )

def _parent_handoff_context(
    conn: sqlite3.Connection,
    task_id: str,
) -> Optional[dict[str, Any]]:
    for parent_id in _kb.parent_ids(conn, task_id):
        parent = _kb.get_task(conn, parent_id)
        if parent is None or parent.status not in {"done", "archived"}:
            continue
        handoff = _kb.bound_handoff(conn, parent_id)
        if handoff:
            handoff.setdefault("branch_name", parent.branch_name)
            handoff.setdefault("workspace_path", parent.workspace_path)
            handoff["parent_task_id"] = parent_id
            return handoff
    return None

def _merge_same_card_review_handoff(
    conn: sqlite3.Connection,
    task_id: str,
    updated: dict[str, Any],
    supplied: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """A same-card reviewer inherits the implementation handoff verbatim."""
    implementation_handoff = _kb.bound_handoff(conn, task_id)
    if not implementation_handoff.get("head_sha"):
        raise _kb.HandoffValidationError(
            task_id, "implementation handoff head_sha is required"
        )
    for key in _kb.HANDOFF_KEYS:
        if (
            supplied.get(key)
            and implementation_handoff.get(key)
            and supplied[key] != implementation_handoff[key]
        ):
            raise _kb.HandoffValidationError(
                task_id, f"{key} does not match the implementation handoff"
            )
    updated.update(implementation_handoff)
    return updated, _kb._handoff_fields(updated)


def _merge_reviewed_parent_handoff(
    conn: sqlite3.Connection,
    task_id: str,
    updated: dict[str, Any],
    supplied: dict[str, Any],
    effective_goal: Any,
    dependent_children: Any,
    task_contract: dict[str, Any],
    handoff_phase: Optional[str],
) -> Optional[tuple[dict[str, Any], dict[str, Any]]]:
    """A review card with dependents inherits the reviewed parent's handoff."""
    parent_handoff = _parent_handoff_context(conn, task_id)
    if not (parent_handoff and parent_handoff.get("head_sha")):
        return None
    for key in ("base_sha", "head_sha"):
        if supplied.get(key) and supplied[key] != parent_handoff.get(key):
            raise _kb.HandoffValidationError(
                task_id, f"{key} does not match the reviewed parent"
            )
    for key in (
        "base_sha",
        "head_sha",
        "changed_files",
        "branch_name",
        "workspace_path",
        "dirty_state",
        "patch_artifact",
        "patch_sha256",
    ):
        if key in parent_handoff:
            updated[key] = parent_handoff[key]
    updated["handoff_provenance"] = {
        "kind": "reviewed_parent",
        "parent_task_id": parent_handoff["parent_task_id"],
        "parent_provenance": parent_handoff.get("provenance"),
    }
    merged_handoff = _kb._handoff_fields(updated)
    contract_reason = _kb._completion_contract_reason(
        effective_goal,
        merged_handoff.get("changed_files"),
        dependent_children,
        lifecycle_contract=task_contract,
        phase=handoff_phase,
    )
    if contract_reason:
        raise _kb.CompletionContractError(
            task_id,
            contract_reason,
            changed_files=merged_handoff.get("changed_files"),
        )
    return updated, merged_handoff


def _bind_immutable_handoff(
    conn: sqlite3.Connection,
    task_id: str,
    task: Any,
    updated: dict[str, Any],
    supplied: dict[str, Any],
    effective_goal: Any,
    dependent_children: Any,
    task_contract: dict[str, Any],
) -> None:
    """Validate and bind the immutable git handoff fields onto ``updated``."""
    base = str(supplied.get("base_sha") or "").strip()
    head = str(supplied.get("head_sha") or "").strip()
    if not base:
        raise _kb.HandoffValidationError(task_id, "base_sha is required")
    if not head:
        raise _kb.HandoffValidationError(task_id, "head_sha is required")
    assigned_branch = str(task.branch_name or "").strip() or None
    branch = str(supplied.get("branch_name") or assigned_branch or "").strip() or None
    assigned_workspace = str(task.workspace_path or "").strip()
    workspace = str(supplied.get("workspace_path") or assigned_workspace).strip()
    if assigned_branch and branch != assigned_branch:
        raise _kb.HandoffValidationError(
            task_id, f"handoff branch {branch!r} does not match task branch {assigned_branch!r}",
        )
    if assigned_workspace and (
        Path(workspace).expanduser().resolve()
        != Path(assigned_workspace).expanduser().resolve()
    ):
        raise _kb.HandoffValidationError(
            task_id,
            f"handoff workspace {workspace!r} does not match task workspace {assigned_workspace!r}",
        )
    snapshot = _kb._git_snapshot(workspace, branch)
    if snapshot is None:
        raise _kb.HandoffValidationError(
            task_id, f"worktree {workspace or '(unresolved)'!r} is unavailable"
        )
    snapshot_files = snapshot.get("dirty_files") if snapshot is not None else None
    contract_reason = _kb._completion_contract_reason(
        effective_goal,
        snapshot_files,
        dependent_children,
        lifecycle_contract=task_contract,
    )
    if contract_reason:
        raise _kb.CompletionContractError(
            task_id,
            contract_reason,
            changed_files=snapshot_files,
        )
    if branch and snapshot["current_branch"] and snapshot["current_branch"] != branch:
        raise _kb.HandoffValidationError(
            task_id,
            f"worktree is on branch {snapshot['current_branch']!r}, not task branch {branch!r}",
        )
    if snapshot["dirty_files"]:
        raise _kb.HandoffValidationError(
            task_id,
            f"worktree has dirty or untracked files ({', '.join(snapshot['dirty_files'])})",
        )
    resolved_base = _kb._resolve_commit(snapshot["path"], base)
    resolved_head = _kb._resolve_commit(snapshot["path"], head)
    if resolved_base is None or resolved_head is None:
        raise _kb.HandoffValidationError(
            task_id, "base_sha and head_sha must resolve to commits"
        )
    if resolved_head != snapshot["branch_head"]:
        raise _kb.HandoffValidationError(
            task_id, "recorded head_sha does not match the task branch head"
        )
    if not _kb._is_ancestor(snapshot["path"], resolved_base, resolved_head):
        raise _kb.HandoffValidationError(task_id, "base_sha is not an ancestor of head_sha")
    changed_raw = (
        _kb._git_out(
            snapshot["path"], "diff", "--name-only", "-z", resolved_base, resolved_head
        )
        or ""
    )
    updated.update({
        "base_sha": resolved_base,
        "head_sha": resolved_head,
        "changed_files": [name for name in changed_raw.split("\0") if name],
        "branch_name": branch,
        "workspace_path": workspace,
        "dirty_state": "clean",
    })

def _prepare_completion_handoff(
    conn: sqlite3.Connection,
    task_id: str,
    metadata: Optional[dict],
    *,
    phase: Optional[str] = None,
) -> tuple[Optional[dict], dict[str, Any]]:
    task = _kb.get_task(conn, task_id)
    if task is None:
        return metadata, {}
    updated = dict(metadata) if isinstance(metadata, dict) else {}
    supplied = _kb._handoff_fields(updated)
    dependent_children = _handoff_children(conn, task_id)
    effective_goal = _kb.get_effective_goal(conn, task_id)
    task_contract = task.lifecycle_contract or {}
    is_review_card = task_contract.get("kind") == "review" or (
        not task_contract
        and str(task.assignee or "").strip().casefold() == "reviewer"
    )
    handoff_phase = phase or ("review" if is_review_card else None)
    contract_reason = _kb._completion_contract_reason(
        effective_goal,
        supplied.get("changed_files"),
        dependent_children,
        lifecycle_contract=task_contract,
        phase=handoff_phase,
    )
    if contract_reason:
        raise _kb.CompletionContractError(
            task_id,
            contract_reason,
            changed_files=supplied.get("changed_files"),
        )
    if (
        task.workflow_template_id == "kanban_swarm_v1"
        and task_contract.get("kind") != "code"
    ):
        return metadata, supplied
    if phase in {"review", "validation"}:
        handoff_error = _parent_handoff_start_error(conn, task_id, phase=phase)
        if handoff_error is not None:
            raise _kb.HandoffValidationError(task_id, handoff_error["reason"])
    # A reviewer handing off to a tester reviews the implementation's exact
    # commit; do not require a second commit in the reviewer's scratch workspace.
    if (
        phase == "review"
        and task_contract.get("kind") == "code"
        and task_contract.get("review_mode") == "same_card"
    ):
        return _merge_same_card_review_handoff(conn, task_id, updated, supplied)
    if dependent_children and is_review_card:
        merged = _merge_reviewed_parent_handoff(
            conn, task_id, updated, supplied, effective_goal,
            dependent_children, task_contract, handoff_phase,
        )
        if merged is not None:
            return merged

    requires_immutable = (
        task_contract.get("kind") == "code"
        or task.workspace_kind == "worktree"
        or any(
            supplied.get(key)
            for key in ("base_sha", "head_sha", "changed_files", "patch_artifact")
        )
    )
    if (
        (not dependent_children and task_contract.get("kind") != "code")
        or not requires_immutable
    ):
        return metadata, supplied
    _bind_immutable_handoff(
        conn, task_id, task, updated, supplied, effective_goal,
        dependent_children, task_contract,
    )
    recovery = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? AND kind = 'handoff_requeued' "
        "ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    if recovery:
        payload = _kb._json_dict(recovery["payload"])
        updated["provenance"] = {
            "kind": "legacy_handoff_recompletion",
            "actor": payload.get("actor"),
            "reason": payload.get("reason"),
            "supersedes_completion_event_id": payload.get(
                "supersedes_completion_event_id"
            ),
        }
    normalized_handoff = _kb._handoff_fields(updated)
    contract_reason = _kb._completion_contract_reason(
        effective_goal,
        normalized_handoff.get("changed_files"),
        dependent_children,
        lifecycle_contract=task_contract,
    )
    if contract_reason:
        raise _kb.CompletionContractError(
            task_id,
            contract_reason,
            changed_files=normalized_handoff.get("changed_files"),
        )
    return updated, normalized_handoff

def _worktree_owner_repo(workspace: str) -> Optional[Path]:
    """The repository that owns a task worktree path, when the checkout is gone.

    ``<repo>/.worktrees/<task>`` is the only shape the dispatcher materializes, so the
    owner is derivable. Anything else returns ``None`` and keeps the strict refusal.
    """
    path = Path(str(workspace or "")).expanduser()
    if path.parent.name != ".worktrees":
        return None
    repo = path.parent.parent
    git_path = repo / ".git"
    return repo if git_path.is_dir() or git_path.is_file() else None


def _parent_handoff_start_error(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    phase: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    task = _kb.get_task(conn, task_id)
    if task is None or task.workflow_template_id == "kanban_swarm_v1":
        return None
    contract = task.lifecycle_contract or {}
    is_role_card = contract.get("kind") in {"review", "validation"} or (
        not contract and str(task.assignee or "").strip().casefold() in _kb.HANDOFF_CHILD_ASSIGNEES
    )
    same_card_review = (
        contract.get("kind") == "code"
        and contract.get("review_mode") == "same_card"
        and (task.status == "review" or phase == "review")
    )
    if not is_role_card and not same_card_review:
        return None
    parent_ids = [task_id] if same_card_review else _kb.parent_ids(conn, task_id)
    for parent_id in parent_ids:
        parent = task if same_card_review else _kb.get_task(conn, parent_id)
        if parent is None or (
            not same_card_review and parent.status not in {"done", "archived"}
        ):
            continue
        handoff = _kb.bound_handoff(conn, parent_id)
        expected = handoff.get("head_sha")
        if not expected and (
            parent.lifecycle_contract
            and parent.lifecycle_contract.get("kind") == "code"
            and parent.lifecycle_contract.get("review_mode") == "same_card"
        ):
            expected = _latest_head(conn, parent_id)
        if not expected:
            return {
                "kind": "handoff_unverifiable",
                "parent_id": parent_id,
                "reason": "parent completion has no head_sha",
            }
        provenance = handoff.get("handoff_provenance")
        reviewed_parent = (
            isinstance(provenance, dict) and provenance.get("kind") == "reviewed_parent"
        )
        if reviewed_parent:
            # A detached reviewed-parent handoff records no branch; resolve the
            # recorded workspace HEAD instead of the review card's stale branch.
            branch = str(handoff.get("branch_name") or "").strip() or None
            workspace = str(handoff.get("workspace_path") or "").strip()
        else:
            branch = handoff.get("branch_name") or parent.branch_name
            workspace = handoff.get("workspace_path") or parent.workspace_path
        snapshot = _kb._git_snapshot(workspace, branch)
        checkout_absent = snapshot is None
        if checkout_absent:
            # A reclaimed checkout is not missing evidence: the branch and the commit
            # are the approval, so resolve them from the repository that owns the
            # worktree path. Refusing here parked reviews with no board-visible reason.
            owner = _worktree_owner_repo(workspace)
            if owner is not None:
                snapshot = _kb._git_snapshot(str(owner), branch)
        actual = snapshot["branch_head"] if snapshot else None
        if actual is None:
            return {
                "kind": "handoff_unverifiable",
                "parent_id": parent_id,
                "expected_head_sha": expected,
                "reason": "parent branch/worktree head is unavailable",
            }
        if reviewed_parent and not checkout_absent and snapshot["dirty_files"]:
            return {
                "kind": "handoff_unverifiable",
                "parent_id": parent_id,
                "expected_head_sha": expected,
                "reason": "reviewed parent worktree is dirty",
            }
        resolved = _kb._resolve_commit(snapshot["path"], expected)
        if resolved != actual:
            return {
                "kind": "handoff_head_moved",
                "parent_id": parent_id,
                "expected_head_sha": resolved or expected,
                "actual_head_sha": actual,
                "reason": "parent task branch moved after approval",
            }
    return None

def _record_parent_handoff_start_error(
    conn: sqlite3.Connection,
    task_id: str,
    error: dict[str, Any],
) -> None:
    kind = str(error.get("kind") or "handoff_unverifiable")
    previous = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id DESC LIMIT 1",
        (task_id, kind),
    ).fetchone()
    if previous and _kb._json_dict(previous["payload"]) == error:
        return
    _kb._append_event(conn, task_id, kind, error)

