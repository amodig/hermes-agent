"""Kanban claim, dependency, and stale-worker lifecycle paths."""
from __future__ import annotations

import sqlite3
import time
from typing import Any, Optional

from hermes_cli.kanban_db_connect import _claim_connection_is_current, _dispatch_admission_lock
from hermes_cli.kanban_db_lazy import _kb
from hermes_cli import kanban_runtime as _kr
from hermes_cli.kanban_db_lifecycle_evidence import (
    _parent_handoff_start_error,
    _record_parent_handoff_start_error,
)
from hermes_cli.kanban_lifecycle import (
    LifecycleContractError,
    _forceable_dependency_override,
    evaluate_dependencies,
    safe_decode_contract,
)

def _parents_satisfied(conn: sqlite3.Connection, task_id: str) -> bool:
    """Compatibility adapter for every dependency gate."""
    return bool(evaluate_dependencies(conn, task_id).get("satisfied"))

def _runtime_claim_metadata(
    runtime_identity: Any = None,
    worker_pid: Optional[int] = None,
    worker_start_time: Optional[int] = None,
    preparation_id: Optional[str] = None,
) -> Optional[dict[str, Any]]:
    if (
        runtime_identity is None
        and worker_pid is None
        and worker_start_time is None
        and preparation_id is None
    ):
        return None
    if (
        runtime_identity is None
        or worker_pid is None
        or worker_start_time is None
        or preparation_id is None
    ):
        raise LifecycleContractError(
            "runtime identity, worker pid, worker start time, and preparation id are all required"
        )
    from hermes_cli.kanban_runtime import decode_identity

    value = runtime_identity.as_dict() if hasattr(runtime_identity, "as_dict") else runtime_identity
    identity = decode_identity(value)
    if identity.pid != int(worker_pid) or identity.start_time != int(worker_start_time):
        raise LifecycleContractError("runtime identity does not match the worker pid/start time")
    return {
        "runtime_identity": identity.as_dict(),
        "worker_pid": int(worker_pid),
        "worker_start_time": int(worker_start_time),
        "preparation_id": str(preparation_id),
    }


_CLAIM_EXECUTION_FIELDS = (
    "version",
    "assignee",
    "tenant",
    "workspace_kind",
    "workspace_path",
    "branch_name",
    "max_runtime_seconds",
    "workflow_template_id",
    "current_step_key",
    "skills",
    "model_override",
    "provider_override",
    "reasoning_effort",
    "goal_mode",
    "goal_max_turns",
)


def _claim_execution_snapshot(task: Any) -> tuple[Any, ...]:
    return tuple(
        tuple(getattr(task, field, None) or ())
        if field == "skills"
        else getattr(task, field, None)
        for field in _CLAIM_EXECUTION_FIELDS
    )


def _claim_snapshot_matches(
    conn: sqlite3.Connection, task_id: str, expected_task: Any,
) -> bool:
    current = _kb.get_task(conn, task_id)
    return (
        current is not None
        and _claim_execution_snapshot(current) == _claim_execution_snapshot(expected_task)
    )


def _claim_rejected_for_snapshot(
    conn: sqlite3.Connection, task_id: str,
) -> None:
    _kb._append_event(
        conn,
        task_id,
        "claim_rejected",
        {"reason": "dispatch_snapshot_changed"},
    )


def _forced_promotion_active(conn: sqlite3.Connection, task_id: str) -> bool:
    """Keep a forced promotion live until a claim succeeds."""
    row = conn.execute(
        "SELECT kind, payload FROM task_events "
        "WHERE task_id = ? AND kind IN ('promoted_manual', 'claimed') "
        "ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    return bool(
        row is not None
        and _kb._row_get(row, "kind") == "promoted_manual"
        and _kb._json_dict(_kb._row_get(row, "payload")).get("forced") is True
    )


def _claim_and_open_run(
    conn: sqlite3.Connection, task_id: str, source_status: str, lock: str, expires: int, now: int,
    *, event_extra: Optional[dict] = None, runtime_claim: Optional[dict[str, Any]] = None,
    expected_task: Any = None, pr_continuation: Optional[dict[str, Any]] = None,
) -> Optional[int]:
    """CAS ``source_status -> running``, open a run row, emit ``claimed``; None
    when the CAS lost. Caller holds the txn. ``pr_continuation`` is the accepted
    ``continue_existing_pr`` authorization this claim consumes: it is bound to
    the run (``metadata.pr_continuation``) and its event id recorded on
    ``claimed`` so downstream surfaces render the claim-time provenance rather
    than re-inferring authority later."""
    if expected_task is not None and not _claim_snapshot_matches(conn, task_id, expected_task):
        _claim_rejected_for_snapshot(conn, task_id)
        return None
    cur = conn.execute(
        f"""
        UPDATE tasks
           SET status        = 'running',
               claim_lock    = ?,
               claim_expires = ?,
               worker_pid    = ?,
               started_at    = COALESCE(started_at, ?)
         WHERE id = ?
           AND status = '{source_status}'
           AND claim_lock IS NULL
        """,
        (
            lock,
            expires,
            runtime_claim.get("worker_pid") if runtime_claim else None,
            now,
            task_id,
        ),
    )
    if cur.rowcount != 1:
        return None
    trow = conn.execute(
        "SELECT assignee, max_runtime_seconds, current_step_key, workspace_path, "
        "branch_name, lifecycle_contract, reasoning_effort FROM tasks WHERE id = ?", (task_id,),
    ).fetchone()
    run_metadata = dict(runtime_claim or {})
    host_epoch = _kr.current_host_epoch()
    if host_epoch:
        # Additive provenance, outside the sealed runtime-identity fingerprint:
        # the reclaim path uses it to tell a dead worker from a replaced host
        # (#43). Historical runs are deliberately left untouched.
        run_metadata["host_epoch"] = host_epoch
    if pr_continuation:
        run_metadata["pr_continuation"] = dict(pr_continuation)
    contract = safe_decode_contract(_kb._row_get(trow, "lifecycle_contract"))
    if source_status == "ready" and contract and contract.get("kind") == "code":
        run_metadata["lifecycle_routing"] = {
            "implementer": trow["assignee"],
            "reviewer": contract.get("reviewer"),
            "workspace_path": trow["workspace_path"],
            "branch_name": trow["branch_name"],
        }
        # Remember what this claim displaces. An attempt that is then refused in the
        # wrong phase restores it rather than silently destroying the binding (#72).
        displaced = conn.execute(
            "SELECT candidate_run_id FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        displaced_run = _kb._row_get(displaced, "candidate_run_id")
        if displaced_run is not None:
            run_metadata["superseded_candidate"] = {"run_id": int(displaced_run)}
        conn.execute("UPDATE tasks SET candidate_run_id = NULL WHERE id = ?", (task_id,))
    run_cur = conn.execute(
        """
        INSERT INTO task_runs (
            task_id, profile, step_key, status, metadata,
            claim_lock, claim_expires, worker_pid, max_runtime_seconds,
            started_at
        ) VALUES (?, ?, ?, 'running', ?, ?, ?, ?, ?, ?)
        """,
        (
            task_id,
            trow["assignee"] if trow else None,
            trow["current_step_key"] if trow else None,
            _kb._json_or_null(run_metadata or None),
            lock,
            expires,
            runtime_claim.get("worker_pid") if runtime_claim else None,
            trow["max_runtime_seconds"] if trow else None,
            now,
        ),
    )
    run_id = run_cur.lastrowid
    conn.execute("UPDATE tasks SET current_run_id = ? WHERE id = ?", (run_id, task_id))
    _kb._append_event(
        conn, task_id, "claimed",
        {
            "lock": lock, "expires": expires, "run_id": run_id,
            **(event_extra or {}),
            # Requested effort at the successful claim, bound to this run. Not the
            # provider-effective effort (the transport may clamp) and never
            # rewritten by later card updates or run-metadata merges.
            "reasoning_effort": trow["reasoning_effort"] if trow else None,
            **(
                {"pr_continuation_event_id": pr_continuation["event_id"]}
                if pr_continuation else {}
            ),
        },
        run_id=run_id,
    )
    return run_id

def _claim_assignee_matches(conn: sqlite3.Connection, task_id: str, expect_assignee: Optional[str]) -> bool:
    # The caller holds the write lock through every pre-claim side effect and the final CAS.
    return expect_assignee is None or conn.execute(
        "SELECT 1 FROM tasks WHERE id = ? AND assignee = ?", (task_id, expect_assignee),
    ).fetchone() is not None


def claim_task(
    conn: sqlite3.Connection, task_id: str, *, ttl_seconds: Optional[int] = None,
    claimer: Optional[str] = None, runtime_identity: Any = None,
    worker_pid: Optional[int] = None, worker_start_time: Optional[int] = None,
    preparation_id: Optional[str] = None,
    expected_task: Any = None,
    expect_assignee: Optional[str] = None,
    fire_hook: bool = True,
) -> Optional[_kb.Task]:
    """Atomically transition ``ready -> running``.

    Returns the claimed ``Task`` on success, ``None`` if the task is not
    claimable, its assignee changed, or shared admission is busy/unavailable.
    """
    runtime_claim = _runtime_claim_metadata(
        runtime_identity, worker_pid, worker_start_time, preparation_id,
    )
    now = int(time.time())
    lock = claimer or _kb._claimer_id()
    expires = now + _kb._resolve_claim_ttl_seconds(ttl_seconds)
    with _dispatch_admission_lock(allow_nested=True) as acquired:
        if not acquired or not _claim_connection_is_current(conn):
            return None
        with _kb.write_txn(conn):
            if not _claim_assignee_matches(conn, task_id, expect_assignee):
                return None
            handoff_error = _parent_handoff_start_error(conn, task_id)
            if handoff_error is not None:
                _record_parent_handoff_start_error(conn, task_id, handoff_error)
                return None
            dependencies = evaluate_dependencies(conn, task_id)
            # Single enforcement point: never ready -> running with an undone
            # parent, whichever writer set 'ready'. Demote to 'todo';
            if not dependencies["satisfied"] and not (
                _forced_promotion_active(conn, task_id)
                and _forceable_dependency_override(dependencies)
            ):
                conn.execute(
                    "UPDATE tasks SET status = 'todo' "
                    "WHERE id = ? AND status = 'ready'", (task_id,),
                )
                _kb._append_event(
                    conn,
                    task_id,
                    "claim_rejected",
                    {"reason": "dependencies_unsatisfied", "blockers": dependencies["blockers"]},
                )
                return None
            # PR fence (#39): the pre-claim guard can pass and an unauthorized PR URL
            # can still arrive while a deferred worker is being prepared, so the
            # acknowledgment is re-checked here, in the same transaction that would
            # open the run. A hold is not a worker failure — no run, no grant, no
            # failure counter.
            continuation = _kb._pr_continuation(conn, task_id)
            if _kb._active_pr_guard_reason(conn, task_id) is not None:
                _kb._append_event(conn, task_id, "claim_rejected", {"reason": "active_pr"})
                return None
            # Close a leaked prior run so the CAS below doesn't strand it.
            _kb._reclaim_dangling_run(
                conn, task_id, statuses=("ready",), now=now, note="invariant recovery on re-claim",
            )
            run_id = _claim_and_open_run(
                conn, task_id, "ready", lock, expires, now,
                runtime_claim=runtime_claim, expected_task=expected_task,
                pr_continuation=continuation,
            )
            if run_id is None:
                return None
            claimed = _kb.get_task(conn, task_id)
    if fire_hook:
        _kb._fire_task_hook("kanban_task_claimed", claimed, task_id, run_id)
    return claimed

def claim_review_task(
    conn: sqlite3.Connection, task_id: str, *, ttl_seconds: Optional[int] = None,
    claimer: Optional[str] = None, runtime_identity: Any = None,
    worker_pid: Optional[int] = None, worker_start_time: Optional[int] = None,
    preparation_id: Optional[str] = None,
    expected_task: Any = None,
    expect_assignee: Optional[str] = None,
    fire_hook: bool = True,
) -> Optional[_kb.Task]:
    """Atomic ``review -> running`` (None when lost or admission is unavailable).

    Parents are re-checked (one may have reopened meanwhile) and a NEW run
    tracks the reviewer separately from the implementer.
    """
    runtime_claim = _runtime_claim_metadata(
        runtime_identity, worker_pid, worker_start_time, preparation_id,
    )
    now = int(time.time())
    lock = claimer or _kb._claimer_id()
    expires = now + _kb._resolve_claim_ttl_seconds(ttl_seconds)
    with _dispatch_admission_lock(allow_nested=True) as acquired:
        if not acquired or not _claim_connection_is_current(conn):
            return None
        with _kb.write_txn(conn):
            if not _claim_assignee_matches(conn, task_id, expect_assignee):
                return None
            handoff_error = _parent_handoff_start_error(conn, task_id)
            if handoff_error is not None:
                _record_parent_handoff_start_error(conn, task_id, handoff_error)
                return None
            dependencies = evaluate_dependencies(conn, task_id)
            if not dependencies["satisfied"] and not (
                _forced_promotion_active(conn, task_id)
                and _forceable_dependency_override(dependencies)
            ):
                demoted = conn.execute(
                    "UPDATE tasks SET status = 'todo' "
                    "WHERE id = ? AND status = 'review' AND claim_lock IS NULL", (task_id,),
                )
                if demoted.rowcount == 1:
                    _kb._append_event(
                        conn,
                        task_id,
                        "dependency_wait",
                        {
                            "reason": "dependencies_unsatisfied",
                            "blockers": dependencies["blockers"],
                            "source_status": "review",
                        },
                    )
                return None
            run_id = _claim_and_open_run(
                conn, task_id, "review", lock, expires, now,
                event_extra={"source_status": "review"},
                runtime_claim=runtime_claim, expected_task=expected_task,
                # The review lane stays exempt from the PR *fence* (a PR is the input
                # to a review), but a live continuation still binds: on a same-card
                # review the reviewer is reviewing the already-published PR, and must
                # be told to keep reviewing it rather than open a replacement.
                pr_continuation=_kb._pr_continuation(conn, task_id),
            )
            if run_id is None:
                return None
            claimed = _kb.get_task(conn, task_id)
    if fire_hook:
        _kb._fire_task_hook("kanban_task_claimed", claimed, task_id, run_id)
    return claimed

def release_stale_claims(
    conn: sqlite3.Connection, *, signal_fn=None, failure_limit: Optional[int] = None,
    auto_blocked: Optional[list[str]] = None,
) -> int:
    """Reclaim ``running`` tasks whose claim expired; returns the count reclaimed.
    Append committed breaker trips to ``auto_blocked`` when supplied.

    A host-local worker that is still alive gets its claim *extended* instead
    (a slow model can sit longer than the TTL inside one tool-free call, so no
    heartbeat) — unless ``last_heartbeat_at`` is older than
    ``DEFAULT_CLAIM_HEARTBEAT_MAX_STALE_SECONDS`` (wedged; ``_touch_activity``
    keeps any genuinely active worker fresh). Safe to call often.

    Reclaiming a live worker mid-flight produces the spawn- then-immediately-reclaim loop seen on slow
    models that spend longer than ``DEFAULT_CLAIM_TTL_SECONDS`` inside a single tool-free LLM call (#23025):
    no tool calls means no ``kanban_heartbeat``, even though the subprocess is healthy.
    Backstop (#29747 gap 3): if the worker's PID is still alive but its ``last_heartbeat_at`` is stale by
    more than ``DEFAULT_CLAIM_HEARTBEAT_MAX_STALE_SECONDS`` (1h), the worker has been making no observable
    progress and we reclaim anyway — even if ``_pid_alive`` is still true. This catches the
    wedged-in-a-logic-loop case where the process is technically running but accomplishing nothing.
    ``_touch_activity`` (run_agent.py) bridges chunk-level liveness into ``last_heartbeat_at`` via #31752,
    so any genuinely active worker keeps its heartbeat fresh as a side effect of normal API traffic.
    ``enforce_max_runtime`` and ``detect_crashed_workers`` remain the upper bounds for genuinely wedged or
    dead workers.
    """
    now = int(time.time())
    reclaimed = 0
    host_prefix = _kb._host_prefix()
    stale = conn.execute(
        "SELECT id, claim_lock, worker_pid, worker_started_at, claim_expires, last_heartbeat_at, "
        "       assignee "
        "FROM tasks "
        "WHERE status = 'running' AND claim_expires IS NOT NULL "
        "  AND claim_expires < ?", (now,),
    ).fetchall()
    from hermes_cli.kanban_owner_recovery import (
        owner_reclaim_blocked, owner_reclaim_blocked_after_kill, reclaim_error,
    )

    for row in stale:
        if owner_reclaim_blocked(conn, row["id"]):
            continue
        host_local = (row["claim_lock"] or "").startswith(host_prefix)
        hb = _kb._to_epoch(row["last_heartbeat_at"])
        # Backstop: a heartbeat older than the max-stale threshold means no
        # observable progress — reclaim even if the PID is alive (logic loop).
        heartbeat_stale = hb is not None and (now - hb) > _kb.DEFAULT_CLAIM_HEARTBEAT_MAX_STALE_SECONDS
        started_at = row["worker_started_at"]
        if (host_local and row["worker_pid"] and _kb._worker_alive(row["worker_pid"], started_at)
                and not heartbeat_stale):
            _kb._extend_live_stale_claim(conn, row, now)
            continue

        termination = _kb._terminate_reclaimed_worker(
            row["worker_pid"], row["claim_lock"], signal_fn=signal_fn, started_at=started_at,
        )
        # A live worker of ours must keep its claim (else a duplicate spawns beside it).
        if _kb._worker_survived_termination(termination):
            _kb._defer_reclaim_for_live_worker(
                conn, row["id"], row["claim_lock"], now, termination,
                reason="ttl_expired_worker_alive",
            )
            continue
        with _kb.write_txn(conn):
            # An interpreter may have bound without changing worker_pid or claim_lock.
            if owner_reclaim_blocked_after_kill(
                conn, row["id"], signalled=bool(termination.get("termination_attempted")),
            ):
                continue
            retry_status = _kb._retry_status_for_run(conn, row["id"])
            cur = conn.execute(
                "UPDATE tasks SET status = ?, claim_lock = NULL, "
                "claim_expires = NULL, worker_pid = NULL, worker_started_at = NULL "
                "WHERE id = ? AND status = 'running' AND claim_lock IS ? "
                "AND claim_expires IS NOT NULL AND claim_expires < ? "
                "AND worker_pid IS ?",
                (retry_status, row["id"], row["claim_lock"], now, row["worker_pid"]),
            )
            if cur.rowcount != 1:
                continue
            error = reclaim_error(conn, row["id"], row["claim_lock"])
            run_id = _kb._record_reclaim(
                conn, row["id"], termination,
                error=error,
                payload={
                    "stale_lock": row["claim_lock"],
                    "worker_pid": _kb._opt_int(row["worker_pid"]),
                    "claim_expires": _kb._to_epoch(row["claim_expires"]),
                    "last_heartbeat_at": hb,
                    "now": now,
                    "host_local": host_local,
                    "heartbeat_stale": bool(heartbeat_stale),
                    "retry_status": retry_status,
                },
            )
            reclaimed += 1
            tripped = _kb._record_task_failure(
                conn, row["id"], error,
                outcome="reclaimed", failure_limit=failure_limit,
                release_claim=False, end_run=False,
                event_payload_extra={"worker_pid": _kb._opt_int(row["worker_pid"]), "retry_status": retry_status},
            )
        if tripped and auto_blocked is not None:
            auto_blocked.append(row["id"])
        # Post-commit observer; every non-reclaim branch ``continue``d above.
        if _kb._kanban_observer_consumed("on_kanban_worker_stale_claim"):
            _kb._fire_kanban_lifecycle_hook(
                "on_kanban_worker_stale_claim", row["id"], board=_kb.get_current_board(),
                assignee=row["assignee"], run_id=run_id, worker_pid=_kb._opt_int(row["worker_pid"]),
                heartbeat_stale=bool(heartbeat_stale), retry_status=retry_status,
            )
    return reclaimed
def _landing_status_after_parents(conn: sqlite3.Connection, task_id: str) -> str:
    """``ready`` if every parent is terminal else ``todo`` — the re-gate shared by
    unblock/reopen so neither can spawn a child whose upstream is unfinished."""
    return _kb._lifecycle_ready_status(conn, task_id) if _parents_satisfied(conn, task_id) else "todo"
