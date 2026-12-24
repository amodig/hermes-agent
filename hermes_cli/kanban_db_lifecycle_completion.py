"""Kanban completion, review handoff, and artifact lifecycle paths."""
from __future__ import annotations

import contextlib
import json
import re
import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable, Optional

from hermes_cli.kanban_db_lazy import _kb
from hermes_cli.kanban_db_lifecycle_claims import (
    _landing_status_after_parents,
    _parents_satisfied,
)
from hermes_cli.kanban_db_lifecycle_evidence import (
    _capture_acceptance,
    _completion_contract_snapshot,
    _emit_acceptance_changes,
    _implementation_routing,
    _latest_lifecycle_run_id,
)
from hermes_cli.kanban_db_receipts import receipt_runtime_identity
from hermes_cli.kanban_db_receipts import restored_candidate_run
from hermes_cli.kanban_db_lifecycle_rework import _prior_reviewer
from hermes_cli.kanban_lifecycle import LifecycleEvidenceError, get_lifecycle_state

class ArtifactPreservationError(RuntimeError):
    """Raised when a declared scratch deliverable cannot be preserved."""


def _finish_synthetic_run(
    conn: sqlite3.Connection,
    task_id: str,
    run_id: int,
    *,
    outcome: str,
    summary: Optional[str],
    metadata: Optional[dict],
) -> None:
    conn.execute(
        "UPDATE task_runs SET status = ?, outcome = ?, summary = ?, metadata = ? "
        "WHERE id = ? AND task_id = ?",
        (
            outcome,
            outcome,
            summary,
            _kb._json_or_null(metadata),
            run_id,
            task_id,
        ),
    )

def _completion_mode_general(
    conn: sqlite3.Connection,
    task_before: Any,
    task_id: str,
    verdict: Optional[str],
) -> Optional[str]:
    if verdict is not None:
        raise LifecycleEvidenceError("general tasks cannot carry a lifecycle verdict")
    return None


def _completion_mode_review(
    conn: sqlite3.Connection,
    task_before: Any,
    task_id: str,
    verdict: Optional[str],
) -> str:
    if verdict is None:
        raise LifecycleEvidenceError("review completion requires verdict=APPROVE or REQUEST_CHANGES")
    if str(verdict).strip().upper() not in {"APPROVE", "REQUEST_CHANGES"}:
        raise LifecycleEvidenceError("review completion verdict must be APPROVE or REQUEST_CHANGES")
    return "review"


def _completion_mode_validation(
    conn: sqlite3.Connection,
    task_before: Any,
    task_id: str,
    verdict: Optional[str],
) -> str:
    if verdict is None:
        raise LifecycleEvidenceError("validation completion requires verdict=PASS or FAIL")
    if str(verdict).strip().upper() not in {"PASS", "FAIL"}:
        raise LifecycleEvidenceError("validation completion verdict must be PASS or FAIL")
    return "validation"


def handoff_phase(conn: sqlite3.Connection, task_before: Any) -> Optional[str]:
    """The lifecycle phase a card's next handoff belongs to, from persisted state.

    ``None`` for general / untyped / unknown contracts — those keep the generic
    goal judging and writer validation. Callers must never derive this from a
    supplied verdict, summary, role name, or goal wording: the phase decides
    which rubric the judge applies, so it is read from the card only.
    """
    contract = getattr(task_before, "lifecycle_contract", None)
    task_id = getattr(task_before, "id", None)
    if not task_id or not isinstance(contract, dict):
        return None
    kind = contract.get("kind")
    if kind == "review":
        return "review"
    if kind == "validation":
        return "validation"
    if kind != "code":
        return None
    claimed_event = (
        _kb._latest_event(conn, task_id, "claimed", task_before.current_run_id)
        if task_before.current_run_id
        else None
    )
    claimed_source = _kb._json_dict(_kb._row_get(claimed_event, "payload")).get("source_status")
    completed_review = (
        task_before.status == "done"
        and contract.get("review_mode") == "same_card"
        and get_lifecycle_state(conn, task_id).get("review_verdict") is not None
    )
    if (
        task_before.status == "review"
        or claimed_source == "review"
        or completed_review
    ):
        return "review"
    if task_before.current_run_id:
        # A live claim that is not a review claim is implementation work: an
        # operator promotion or unblock supersedes older review-resume history,
        # which is otherwise still the newest resumable event on the card.
        return "implementation"
    if _kb._resume_status_from_events(conn, task_id) == "review":
        return "review"
    return "implementation"


def handoff_evidence(conn: sqlite3.Connection, task_before: Any) -> Optional[dict]:
    """Persisted candidate revision for a review/validation-phase handoff.

    The completion writer derives the reviewed revision itself, inside
    ``_stamp_lifecycle_metadata``, after the goal gate has already run — and the
    bundled review flow records findings rather than a head in its handoff
    metadata. Hand the judge the revision that is already durable on the card so
    an approval cannot look evidence-free. ``None`` when the card is not in a
    review/validation phase or has no candidate head yet.
    """
    contract = getattr(task_before, "lifecycle_contract", None)
    if not isinstance(contract, dict) or handoff_phase(conn, task_before) not in {
        "review", "validation"
    }:
        return None
    candidate_task_id = (
        getattr(task_before, "id", None)
        if contract.get("kind") == "code"
        else contract.get("candidate_task_id")
    )
    if not candidate_task_id:
        return None
    candidate_task_id = str(candidate_task_id)
    # The card's own projection is authoritative: it resolves the pinned
    # candidate run, whereas latest_handoff can be shadowed by a newer review run
    # whose handoff fields live in its lifecycle envelope.
    head_sha = get_lifecycle_state(conn, candidate_task_id).get("head_sha")
    if not isinstance(head_sha, str) or not head_sha.strip():
        head_sha = _kb.latest_handoff(conn, candidate_task_id).get("head_sha")
    evidence: dict = {"candidate_task_id": candidate_task_id}
    if isinstance(head_sha, str) and head_sha.strip():
        evidence["reviewed_head_sha"] = head_sha
    return evidence


def _completion_mode_code(
    conn: sqlite3.Connection,
    task_before: Any,
    task_id: str,
    verdict: Optional[str],
) -> Optional[str]:
    typed_phase = handoff_phase(conn, task_before)
    if typed_phase == "review":
        if verdict is None:
            raise LifecycleEvidenceError("same-card review completion requires a verdict")
        if str(verdict).strip().upper() not in {"APPROVE", "REQUEST_CHANGES"}:
            raise LifecycleEvidenceError("same-card review verdict must be APPROVE or REQUEST_CHANGES")
    elif verdict is not None:
        raise LifecycleEvidenceError("implementation completion cannot carry a review verdict")
    return typed_phase


_COMPLETION_MODE_HANDLERS = {
    "general": _completion_mode_general,
    "review": _completion_mode_review,
    "validation": _completion_mode_validation,
    "code": _completion_mode_code,
}

def _completion_modes(
    conn: sqlite3.Connection,
    task_before: Any,
    task_id: str,
    verdict: Optional[str],
) -> tuple[Optional[str], bool, bool]:
    typed_phase: Optional[str] = None
    contract = task_before.lifecycle_contract if task_before else None
    if contract:
        handler = _COMPLETION_MODE_HANDLERS.get(contract.get("kind"))
        if handler is not None:
            typed_phase = handler(conn, task_before, task_id, verdict)
        elif verdict is not None:
            raise LifecycleEvidenceError("unknown lifecycle contract cannot carry a verdict")
    elif verdict is not None:
        raise LifecycleEvidenceError("unclassified/general tasks cannot carry a lifecycle verdict")
    same_card_handoff = bool(
        task_before
        and contract
        and contract.get("kind") == "code"
        and contract.get("review_mode") == "same_card"
        and typed_phase == "implementation"
    )
    same_card_changes = bool(
        task_before
        and contract
        and contract.get("kind") == "code"
        and contract.get("review_mode") == "same_card"
        and typed_phase == "review"
        and str(verdict or "").strip().upper() == "REQUEST_CHANGES"
    )
    return typed_phase, same_card_handoff, same_card_changes
def _completion_handoff_kind(
    task_before: Any,
    *,
    typed_phase: Optional[str],
    same_card_handoff: bool,
    same_card_changes: bool,
    verdict: Optional[str],
) -> Optional[str]:
    if same_card_changes:
        return "changes_requested"
    if same_card_handoff:
        return "review_requested"
    contract = task_before.lifecycle_contract if task_before else None
    if not isinstance(contract, dict) or contract.get("kind") != "code":
        return None
    if typed_phase == "implementation" and contract.get("review_mode") == "separate_card":
        return "review_requested"
    if (
        typed_phase == "review"
        and contract.get("review_mode") == "same_card"
        and contract.get("validation_required")
        and str(verdict or "").strip().upper() == "APPROVE"
    ):
        return "validation_requested"
    return None



def _stamp_completion_run(
    conn: sqlite3.Connection,
    task_id: str,
    metadata: Optional[dict],
    *,
    typed_phase: str,
    verdict: Optional[str],
    expected_run_id: Optional[int],
    handoff_kind: Optional[str],
    handoff_summary: Optional[str],
) -> tuple[Optional[dict], Optional[int], Optional[Exception]]:
    """Stamp the lifecycle envelope on the completion run inside the write txn.

    A failed stamp deletes its own synthetic run and leaves the blocking
    event behind; the caller turns the returned error into a refusal.
    """
    stamp_run_id = expected_run_id or _kb._current_run_id(conn, task_id)
    synthetic_run_id: Optional[int] = None
    if stamp_run_id is None:
        synthetic_run_id = _kb._synthesize_ended_run(
            conn,
            task_id,
            outcome=handoff_kind or "completed",
            summary=handoff_summary,
            metadata=metadata,
        )
        stamp_run_id = synthetic_run_id
    # Recheck the grant's candidate inside the completion write transaction;
    # the preflight envelope cannot authorize a binding changed since then.
    try:
        metadata = _kb._stamp_lifecycle_metadata(
            conn,
            task_id,
            metadata,
            phase=typed_phase,
            run_id=stamp_run_id,
            verdict=verdict,
        )
    except LifecycleEvidenceError as error:
        if synthetic_run_id is not None:
            conn.execute(
                "DELETE FROM task_runs WHERE id = ? AND task_id = ?",
                (synthetic_run_id, task_id),
            )
        _kb._append_event(
            conn,
            task_id,
            "completion_blocked_lifecycle",
            {"reason": str(error)},
            run_id=expected_run_id,
        )
        return metadata, None, error
    return metadata, synthetic_run_id, None


def _finalize_completion_run(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    synthetic_run_id: Optional[int],
    handoff_kind: Optional[str],
    handoff_summary: Optional[str],
    metadata: Optional[dict],
    summary: Optional[str],
    result: Optional[str],
    prior_status: Optional[str],
    target_status: str,
) -> Optional[int]:
    """End the active run, synthesizing one for never-claimed review cards."""
    run_outcome = handoff_kind or "completed"
    run_id = _kb._end_run(
        conn,
        task_id,
        outcome=run_outcome,
        status=target_status,
        summary=handoff_summary,
        metadata=metadata,
    )
    if synthetic_run_id is not None:
        _finish_synthetic_run(
            conn,
            task_id,
            synthetic_run_id,
            outcome=run_outcome,
            summary=handoff_summary,
            metadata=metadata,
        )
        return synthetic_run_id
    # Never-claimed task: synthesize a run so the handoff fields survive.
    if run_id is not None or not (
        summary or metadata or result or prior_status == "review"
    ):
        return run_id
    synth_summary, synth_metadata = handoff_summary, metadata
    if prior_status == "review" and not synth_summary and not synth_metadata:
        synth_summary = _kb._REVIEW_APPROVED_NOTE
        synth_metadata = {"source_status": "review", "approval": "manual"}
    return _kb._synthesize_ended_run(
        conn,
        task_id,
        outcome=run_outcome,
        summary=synth_summary,
        metadata=synth_metadata,
    )


def _emit_completion_event(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    handoff_kind: Optional[str],
    handoff_summary: Optional[str],
    prior_status: Optional[str],
    task_before: Any,
    reviewer_profile: Optional[str],
    handoff_reviewer: Optional[str],
    result: Optional[str],
    verified_cards: list[str],
    metadata: Optional[dict],
    run_id: Optional[int],
    target_status: str,
) -> None:
    """Append the one lifecycle event this transition is about."""
    event_summary = handoff_summary
    if prior_status == "review" and not event_summary:
        event_summary = _kb._REVIEW_APPROVED_NOTE
    if handoff_kind == "changes_requested":
        _kb._append_event(
            conn,
            task_id,
            "changes_requested",
            {
                "reason": handoff_summary,
                "implementer": reviewer_profile,
                "reviewer": task_before.assignee if task_before else None,
                "status": target_status,
                "lifecycle": (
                    metadata.get("lifecycle")
                    if isinstance(metadata, dict)
                    else None
                ),
            },
            run_id=run_id,
        )
    elif handoff_kind == "review_requested":
        _kb._append_event(
            conn,
            task_id,
            "review_requested",
            {
                "summary": _kb._first_line(event_summary, 400) or None,
                "implementer": task_before.assignee if task_before else None,
                "reviewer": handoff_reviewer or reviewer_profile,
                "lifecycle": (
                    metadata.get("lifecycle")
                    if isinstance(metadata, dict)
                    else None
                ),
                **(
                    {"candidate_supersession": metadata["candidate_supersession"]}
                    if isinstance(metadata, dict) and "candidate_supersession" in metadata
                    else {}
                ),
            },
            run_id=run_id,
        )
    elif handoff_kind == "validation_requested":
        _kb._append_event(
            conn,
            task_id,
            "validation_requested",
            {
                "summary": _kb._first_line(event_summary, 400) or None,
                "reviewer": handoff_reviewer,
                "lifecycle": (
                    metadata.get("lifecycle")
                    if isinstance(metadata, dict)
                    else None
                ),
            },
            run_id=run_id,
        )
    else:
        _kb._append_event(
            conn,
            task_id,
            "completed",
            _completed_event_payload(result, event_summary, verified_cards, metadata),
            run_id=run_id,
        )

def _commit_completion(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    task_before: Any,
    metadata: Optional[dict],
    preflight_contract: tuple[Any, ...],
    verified_cards: list[str],
    typed_phase: Optional[str],
    same_card_handoff: bool,
    same_card_changes: bool,
    expected_run_id: Optional[int],
    force: bool,
    pr_acceptance: Any,
    now: int,
    handoff_summary: Optional[str],
    summary: Optional[str],
    result: Optional[str],
    verdict: Optional[str],
) -> tuple[bool, Optional[int], Optional[Exception], list[str]]:
    contract_err: Optional[_kb.CompletionContractError] = None
    run_id: Optional[int] = None
    synthetic_run_id: Optional[int] = None
    accepted_task_ids: list[str] = []
    with _artifact_write_txn(conn) as staged_copies:
        # Hard invariant even for human review approval: a parent may have
        # reopened while this task waited.
        if not _parents_satisfied(conn, task_id):
            return False, None, None, accepted_task_ids
        trow = conn.execute(
            "SELECT status, claim_lock, current_run_id, worker_pid, worker_started_at "
            "FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        if trow is None or (expected_run_id is not None and trow["current_run_id"] != expected_run_id):
            return False, None, None, accepted_task_ids
        if expected_run_id is None and not force and _kb._claim_is_live(trow):
            raise _kb.LiveClaimError(task_id)
        if pr_acceptance is not None:
            from hermes_cli.kanban_pr_acceptance_store import record_acceptance
            if not record_acceptance(conn, task_id, pr_acceptance):
                return False, None, None, accepted_task_ids
        if _completion_contract_snapshot(conn, task_id) != preflight_contract:
            contract_err = _kb.CompletionContractError(
                task_id,
                "effective goal revision or dependent review/test graph changed while preparing completion",
            )
            _kb._append_event(
                conn,
                task_id,
                "completion_blocked_contract",
                {"reason": contract_err.reason, "changed_files": contract_err.changed_files},
                run_id=expected_run_id,
            )
        else:
            try:
                metadata, _handoff = _kb._prepare_completion_handoff(
                    conn, task_id, metadata, phase=typed_phase,
                )
            except _kb.CompletionContractError as error:
                _kb._append_event(
                    conn, task_id, "completion_blocked_contract",
                    {"reason": error.reason, "changed_files": error.changed_files},
                    run_id=expected_run_id,
                )
                return False, None, error, accepted_task_ids
            except _kb.HandoffValidationError as error:
                _kb._append_event(
                    conn, task_id, "completion_blocked_handoff",
                    {"reason": error.reason}, run_id=expected_run_id,
                )
                return False, None, error, accepted_task_ids
            handoff_kind = _completion_handoff_kind(
                task_before,
                typed_phase=typed_phase,
                same_card_handoff=same_card_handoff,
                same_card_changes=same_card_changes,
                verdict=verdict,
            )
            if typed_phase is not None:
                metadata, synthetic_run_id, stamp_error = _stamp_completion_run(
                    conn,
                    task_id,
                    metadata,
                    typed_phase=typed_phase,
                    verdict=verdict,
                    expected_run_id=expected_run_id,
                    handoff_kind=handoff_kind,
                    handoff_summary=handoff_summary,
                )
                if stamp_error is not None:
                    return False, None, stamp_error, accepted_task_ids
            prior_status = _kb._task_status(conn, task_id)
            implementation_routing = _implementation_routing(conn, task_id)
            target_status = (
                _landing_status_after_parents(conn, task_id)
                if same_card_changes
                else "review"
                if same_card_handoff
                else "done"
            )
            completed_at = None if target_status != "done" else now
            handoff_reviewer = (
                task_before.lifecycle_contract.get("reviewer")
                if (
                    handoff_kind in {"review_requested", "validation_requested"}
                    and task_before
                    and task_before.lifecycle_contract
                    and task_before.lifecycle_contract.get("kind") == "code"
                )
                else None
            )
            reviewer_profile = (
                handoff_reviewer
                if same_card_handoff
                else implementation_routing.get("implementer")
                if same_card_changes
                else None
            )
            assignee_sql = ", assignee = ?" if reviewer_profile else ""
            sql = """
                    UPDATE tasks
                       SET status       = ?,
                           result       = ?,
                           completed_at = ?,
                           claim_lock   = NULL,
                           claim_expires= NULL,
                           worker_pid   = NULL,
                           worker_started_at = NULL,
                           block_kind   = NULL,
                           block_recurrences = 0
                """ + assignee_sql + """
                     WHERE id = ?
                       AND status IN ('running', 'ready', 'blocked', 'review')
                    """
            params: tuple = (
                target_status,
                result,
                completed_at,
                *((reviewer_profile,) if reviewer_profile else ()),
                task_id,
            )
            if expected_run_id is not None:
                sql += " AND current_run_id = ?"
                params = (*params, int(expected_run_id))
            acceptance_before = _capture_acceptance(conn, task_id)
            if conn.execute(sql, params).rowcount != 1:
                if synthetic_run_id is not None:
                    conn.execute(
                        "DELETE FROM task_runs WHERE id = ? AND task_id = ?",
                        (synthetic_run_id, task_id),
                    )
                return False, None, None, accepted_task_ids
            if same_card_changes:
                conn.execute("UPDATE tasks SET candidate_run_id = NULL WHERE id = ?", (task_id,))
            if (
                typed_phase == "implementation"
                and isinstance(metadata, dict)
                and isinstance(metadata.get("lifecycle"), dict)
            ):
                lifecycle = metadata["lifecycle"]
                conn.execute(
                    "UPDATE tasks SET candidate_run_id = ? WHERE id = ?",
                    (lifecycle.get("candidate_run_id"), task_id),
                )
            if isinstance(metadata, dict):
                staged_copies.extend(_stage_completion_artifacts(conn, task_id, metadata, now))
            run_id = _finalize_completion_run(
                conn,
                task_id,
                synthetic_run_id=synthetic_run_id,
                handoff_kind=handoff_kind,
                handoff_summary=handoff_summary,
                metadata=metadata,
                summary=summary,
                result=result,
                prior_status=prior_status,
                target_status=target_status,
            )
            _emit_completion_event(
                conn,
                task_id,
                handoff_kind=handoff_kind,
                handoff_summary=handoff_summary,
                prior_status=prior_status,
                task_before=task_before,
                reviewer_profile=reviewer_profile,
                handoff_reviewer=handoff_reviewer,
                result=result,
                verified_cards=verified_cards,
                metadata=metadata,
                run_id=run_id,
                target_status=target_status,
            )
            accepted_task_ids = _emit_acceptance_changes(
                conn, acceptance_before, source_task_id=task_id,
            )
    if contract_err is not None:
        raise contract_err
    return True, run_id, None, accepted_task_ids

def _terminal_completion_verdict(
    conn: sqlite3.Connection,
    task_id: str,
    task_before: Any,
    typed_phase: Optional[str],
    verdict: Optional[str],
    metadata: Optional[dict],
) -> Optional[bool]:
    """Idempotency gate for an already-``done`` typed card; ``None`` when not terminal."""
    if not (task_before and task_before.status == "done" and typed_phase is not None):
        return None
    projection = get_lifecycle_state(conn, task_id)
    existing_verdict = (
        projection.get("review_verdict")
        if typed_phase == "review"
        else projection.get("validation_verdict")
        if typed_phase == "validation"
        else None
    )
    if typed_phase in {"review", "validation"}:
        normalized = str(verdict or "").strip().upper()
        if normalized == existing_verdict:
            return True
        raise LifecycleEvidenceError("verdict_conflict: terminal lifecycle verdict differs from stored evidence")
    supplied_head = (
        metadata.get("head_sha")
        if isinstance(metadata, dict)
        else None
    )
    if supplied_head and projection.get("head_sha") and supplied_head != projection["head_sha"]:
        raise LifecycleEvidenceError("verdict_conflict: terminal implementation head differs from stored evidence")
    return True

def complete_task(
    conn: sqlite3.Connection, task_id: str, *, result: Optional[str] = None,
    summary: Optional[str] = None, metadata: Optional[dict] = None,
    created_cards: Optional[Iterable[str]] = None, expected_run_id: Optional[int] = None,
    verdict: Optional[str] = None,
    fire_lifecycle_hook: bool = True, force: bool = False,
) -> bool:
    """``running|ready|blocked|review -> done``; records ``result``.

    ``ready`` is accepted for manual CLI completion, ``review`` for human
    approval; with no active run the handoff fields survive via
    :func:`_synthesize_ended_run`. ``summary`` (defaults to ``result``) and
    ``metadata`` land on the closing run for :func:`build_worker_context`.
    ``created_cards`` are verified first — a phantom id raises
    :class:`HallucinatedCardsError` after an auditable event; afterwards the
    prose is scanned for unresolvable ``t_<hex>`` refs (advisory event only).
    Non-review completion requires substantive result/summary evidence.
    A live worker's run requires ``expected_run_id`` or explicit ``force``.
    """
    task_before = _kb.get_task(conn, task_id)
    typed_phase, same_card_handoff, same_card_changes = _completion_modes(
        conn, task_before, task_id, verdict,
    )
    terminal = _terminal_completion_verdict(
        conn, task_id, task_before, typed_phase, verdict, metadata,
    )
    if terminal is not None:
        return terminal
    now = int(time.time())
    # Cheap pre-check; re-checked inside the txn to close the parent-reopen race.
    if not _parents_satisfied(conn, task_id):
        return False
    preflight_contract = _completion_contract_snapshot(conn, task_id)
    verified_cards = _gate_created_cards(conn, task_id, created_cards, summary or result)
    _gate_empty_completion(conn, task_id, result=result, summary=summary)
    metadata = _merge_completion_prose_artifacts(
        conn, task_id, metadata, summary=summary, result=result,
    )
    try:
        metadata, _handoff = _kb._prepare_completion_handoff(
            conn, task_id, metadata, phase=typed_phase,
        )
    except _kb.CompletionContractError as error:
        with _kb.write_txn(conn):
            _kb._append_event(
                conn,
                task_id,
                "completion_blocked_contract",
                {"reason": error.reason, "changed_files": error.changed_files},
                run_id=expected_run_id,
            )
        raise
    except _kb.HandoffValidationError as error:
        with _kb.write_txn(conn):
            _kb._append_event(
                conn, task_id, "completion_blocked_handoff",
                {"reason": error.reason}, run_id=expected_run_id,
            )
        raise
    if typed_phase is not None:
        stamp_run_id = expected_run_id or (
            task_before.current_run_id if task_before else None
        )
        if stamp_run_id is not None:
            try:
                metadata = _kb._stamp_lifecycle_metadata(
                    conn,
                    task_id,
                    metadata,
                    phase=typed_phase,
                    run_id=stamp_run_id,
                    verdict=verdict,
                )
            except LifecycleEvidenceError as error:
                with _kb.write_txn(conn):
                    _kb._append_event(
                        conn,
                        task_id,
                        "completion_blocked_lifecycle",
                        {"reason": str(error)},
                        run_id=expected_run_id,
                    )
                raise
    handoff_summary = summary if summary is not None else result
    from hermes_cli.kanban_pr_acceptance_store import prepare_acceptance
    pr_acceptance = (
        None if same_card_handoff or same_card_changes
        else prepare_acceptance(conn, task_id, expected_run_id, metadata)
    )
    if pr_acceptance is False:
        return False
    committed, run_id, boundary_error, accepted_task_ids = _commit_completion(
        conn,
        task_id,
        task_before=task_before,
        metadata=metadata,
        preflight_contract=preflight_contract,
        verified_cards=verified_cards,
        typed_phase=typed_phase,
        same_card_handoff=same_card_handoff,
        same_card_changes=same_card_changes,
        expected_run_id=expected_run_id,
        force=force,
        pr_acceptance=pr_acceptance,
        now=now,
        handoff_summary=handoff_summary,
        summary=summary,
        result=result,
        verdict=verdict,
    )
    if boundary_error is not None:
        raise boundary_error
    if not committed:
        return False
    _flag_phantom_prose_refs(conn, task_id, run_id, summary, result, verified_cards)
    # Success wipes the breaker counter (history stays on the event log).
    _kb._clear_failure_counter(conn, task_id)
    _kb.recompute_ready(conn)  # separate txn so children see ``done``
    _done_task = _kb.get_task(conn, task_id)
    acceptance = (
        get_lifecycle_state(conn, task_id).get("acceptance")
        if _done_task and _done_task.lifecycle_contract
        else "accepted"
    )
    direct_hook_run_id = run_id
    if (
        _done_task
        and _done_task.lifecycle_contract
        and _done_task.lifecycle_contract.get("kind") == "code"
        and typed_phase == "review"
        and acceptance == "accepted"
    ):
        direct_hook_run_id = _latest_lifecycle_run_id(conn, task_id, "implementation")
    if _done_task and _done_task.status == "done":
        _kb._cleanup_workspace(conn, task_id)
        if (
            fire_lifecycle_hook
            and acceptance in {"accepted", "not_applicable"}
            and (typed_phase != "review" or direct_hook_run_id is not None)
        ):
            _kb._fire_task_hook(
                "kanban_task_completed",
                _done_task,
                task_id,
                direct_hook_run_id,
                summary=handoff_summary,
            )
    if fire_lifecycle_hook:
        for accepted_task_id in accepted_task_ids:
            if accepted_task_id == task_id:
                continue
            candidate_run_id = _latest_lifecycle_run_id(
                conn, accepted_task_id, "implementation",
            )
            if candidate_run_id is None:
                continue
            accepted_task = _kb.get_task(conn, accepted_task_id)
            _kb._fire_task_hook(
                "kanban_task_completed",
                accepted_task,
                accepted_task_id,
                candidate_run_id,
                summary=handoff_summary,
            )
    return True

def _gate_created_cards(
    conn: sqlite3.Connection, task_id: str, created_cards: Optional[Iterable[str]], preview_text: Optional[str],
) -> list[str]:
    """Verify ``created_cards`` BEFORE the main write txn; returns the verified
    ids. A phantom id is recorded in its own tiny txn (auditable) then raised
    as :class:`HallucinatedCardsError` without touching task state."""
    if not created_cards:
        return []
    verified_cards, phantom_cards = _kb._verify_created_cards(conn, task_id, created_cards)
    if phantom_cards:
        with _kb.write_txn(conn):
            _kb._append_event(
                conn, task_id, "completion_blocked_hallucination",
                {
                    "phantom_cards": phantom_cards,
                    "verified_cards": verified_cards,
                    "summary_preview": _kb._first_line(preview_text, 200) or None,
                },
            )
        raise _kb.HallucinatedCardsError(phantom_cards, task_id)
    return verified_cards

def _gate_empty_completion(
    conn: sqlite3.Connection, task_id: str, *, result: Optional[str], summary: Optional[str],
) -> None:
    row = conn.execute("SELECT status, result FROM tasks WHERE id = ?", (task_id,)).fetchone()
    if row is None or row["status"] == "review":
        return
    if any(value is not None and str(value).strip() for value in (result, summary, row["result"])):
        return
    with _kb.write_txn(conn):
        _kb._append_event(
            conn, task_id, "completion_blocked_empty_result",
            {"result_preview": _kb._first_line(result, 200) or None,
             "summary_preview": _kb._first_line(summary, 200) or None},
        )
    raise _kb.EmptyCompletionError(task_id)


def _discard_staged_copies(copies: Iterable[Path], directory: Path) -> None:
    for path in copies:
        with contextlib.suppress(OSError):
            path.unlink(missing_ok=True)
    with contextlib.suppress(OSError):
        directory.rmdir()


@contextlib.contextmanager
def _artifact_write_txn(conn: sqlite3.Connection):
    """Discard newly copied artifacts if their database transition rolls back."""
    staged: list[Path] = []
    try:
        with _kb.write_txn(conn):
            yield staged
    except Exception:
        if staged:
            _discard_staged_copies(staged, staged[0].parent)
        raise


def _stage_completion_artifacts(
    conn: sqlite3.Connection, task_id: str, metadata: dict, now: int, *,
    uploaded_by: str = "kanban_complete",
) -> list[Path]:
    _persist_scratch_completion_artifacts(conn, task_id, metadata)
    staged = [Path(path) for path in metadata.pop("_staged_artifacts", [])]
    try:
        for path in staged:
            _insert_completion_attachment(
                conn, task_id, filename=path.name, stored_path=str(path),
                size=path.stat().st_size, created_at=now, uploaded_by=uploaded_by,
            )
    except Exception:
        if staged:
            _discard_staged_copies(staged, staged[0].parent)
        raise
    return staged


def _cleaned_artifact_paths(metadata: Any) -> list[str]:
    raw = metadata.get("artifacts") if isinstance(metadata, dict) else None
    if not isinstance(raw, (list, tuple)):
        return []
    return [path.strip() for path in raw if isinstance(path, str) and path.strip()]

def _completed_event_payload(
    result: Optional[str], event_summary: Optional[str], verified_cards: list[str], metadata: Any,
) -> dict:
    """``completed`` event payload: first summary line (400 chars) so gateway
    notifiers / dashboard WS render without a second round-trip; verified
    cards; and ``metadata["artifacts"]`` promoted so the notifier can upload
    them as native attachments without fetching the run row."""
    payload: dict = {
        "result_len": len(result) if result else 0,
        "summary": _kb._first_line(event_summary, 400) or None,
    }
    if verified_cards:
        payload["verified_cards"] = verified_cards
    if isinstance(metadata, dict):
        md_artifacts = metadata.get("artifacts")
        if isinstance(md_artifacts, (list, tuple)):
            cleaned = [str(p).strip() for p in md_artifacts if isinstance(p, str) and str(p).strip()]
            if cleaned:
                payload["artifacts"] = cleaned
        payload.update(_kb._handoff_fields(metadata))
        if isinstance(metadata.get("lifecycle"), dict):
            payload["lifecycle"] = dict(metadata["lifecycle"])
            if metadata["lifecycle"].get("phase") == "implementation" and isinstance(
                metadata.get("candidate_supersession"), dict,
            ):
                payload["candidate_supersession"] = dict(metadata["candidate_supersession"])
    return payload

def _flag_phantom_prose_refs(
    conn: sqlite3.Connection, task_id: str, run_id: Optional[int],
    summary: Optional[str], result: Optional[str], verified_cards: list[str],
) -> None:
    """Advisory post-commit scan of summary+result for unresolvable ``t_<hex>``
    references; emits ``suspected_hallucinated_references`` in its own txn so
    the completion is already durable. Never blocks."""
    scan_text = " ".join(filter(None, [summary, result]))
    if not scan_text:
        return
    phantom_refs = [p for p in _kb._scan_prose_for_phantom_ids(conn, scan_text) if p not in set(verified_cards)]
    if phantom_refs:
        with _kb.write_txn(conn):
            _kb._append_event(
                conn, task_id, "suspected_hallucinated_references",
                {"phantom_refs": phantom_refs, "source": "completion_summary"}, run_id=run_id,
            )

def _merge_completion_prose_artifacts(
    conn: sqlite3.Connection, task_id: str, metadata: Optional[dict], *, summary: Optional[str],
    result: Optional[str],
) -> Optional[dict]:
    """Legacy workers named deliverables only by absolute path in prose; add
    those that exist under the scratch workspace to ``metadata["artifacts"]``
    before cleanup can erase them."""
    workspace = _kb._scratch_workspace(conn, task_id)
    if workspace is None:
        return metadata
    if not _kb._is_managed_scratch_path(workspace):
        return metadata
    text = "\n".join(part for part in (summary, result) if part)
    if not text:
        return metadata
    prefix = re.escape(str(workspace))
    discovered: list[str] = []
    for match in re.finditer(prefix + r"(?:[/\\][^\s`\"'<>]+)", text):
        raw = match.group(0).rstrip(".,;:!?)]}")
        candidate = Path(raw)
        if candidate.is_file():
            discovered.append(str(candidate))
    if not discovered:
        return metadata
    updated = dict(metadata) if isinstance(metadata, dict) else {}
    existing = updated.get("artifacts")
    merged = list(existing) if isinstance(existing, (list, tuple)) else []
    seen = {str(path) for path in merged}
    for path in discovered:
        if path not in seen:
            merged.append(path)
            seen.add(path)
    updated["artifacts"] = merged
    return updated

def _persist_scratch_completion_artifacts(
    conn: sqlite3.Connection, task_id: str, metadata: dict,
) -> None:
    """Copy scratch-workspace completion artifacts before cleanup removes them."""
    raw_artifacts = metadata.get("artifacts")
    if not isinstance(raw_artifacts, (list, tuple)):
        return

    workspace = _kb._scratch_workspace(conn, task_id)
    if workspace is None:
        return
    is_managed, board = _kb._managed_scratch_path_info(workspace)
    if not is_managed:
        return

    try:
        workspace_root = workspace.resolve()
    except OSError:
        return

    attachment_dir = _kb.task_attachments_dir(task_id, board=board)
    persisted: list[str] = []
    used_destinations: set[Path] = set()
    changed = False

    def _discard_copies() -> None:
        _discard_staged_copies(used_destinations, attachment_dir)

    for item in raw_artifacts:
        artifact = str(item).strip() if isinstance(item, str) else ""
        if not artifact:
            continue
        src = Path(artifact).expanduser()
        try:
            resolved_src = src.resolve()
        except OSError:
            persisted.append(artifact)
            continue

        if not resolved_src.is_relative_to(workspace_root):
            persisted.append(artifact)
            continue

        problem = None
        if not src.is_file():
            problem = f"declared scratch artifact is unavailable or not a regular file: {artifact}"
        elif resolved_src.stat().st_size > _kb.KANBAN_ATTACHMENT_MAX_BYTES:
            problem = (
                f"declared scratch artifact exceeds the "
                f"{_kb.KANBAN_ATTACHMENT_MAX_BYTES}-byte limit: {artifact}"
            )
        if problem:
            _discard_copies()
            raise ArtifactPreservationError(problem)

        dest: Optional[Path] = None
        try:
            attachment_dir.mkdir(parents=True, exist_ok=True)
            dest = _unique_attachment_path(attachment_dir, resolved_src.name, used_destinations)
            _copy_capped(resolved_src, dest, artifact)
        except Exception as exc:
            if dest is not None:
                with contextlib.suppress(OSError):
                    dest.unlink(missing_ok=True)
            _discard_copies()
            if isinstance(exc, ArtifactPreservationError):
                raise
            raise ArtifactPreservationError(
                f"could not preserve declared scratch artifact {artifact}: {exc}"
            ) from exc
        used_destinations.add(dest)
        persisted.append(str(dest.resolve()))
        changed = True

    if changed:
        metadata["artifacts"] = persisted
        metadata["_staged_artifacts"] = [
            path for path in persisted if path.startswith(str(attachment_dir.resolve()))
        ]

def _copy_capped(src: Path, dest: Path, artifact: str) -> None:
    """Chunked copy that aborts if the file grows past the attachment cap mid-copy."""
    with src.open("rb") as source_file, dest.open("xb") as destination_file:
        copied = 0
        while chunk := source_file.read(1024 * 1024):
            copied += len(chunk)
            if copied > _kb.KANBAN_ATTACHMENT_MAX_BYTES:
                raise ArtifactPreservationError(
                    f"declared scratch artifact grew beyond the size limit: {artifact}"
                )
            destination_file.write(chunk)

def _insert_completion_attachment(
    conn: sqlite3.Connection, task_id: str, *, filename: str, stored_path: str, size: int,
    created_at: int, uploaded_by: str = "kanban_complete",
) -> None:
    """Record a worker-produced artifact in the existing attachment table."""
    conn.execute(
        "INSERT INTO task_attachments "
        "(task_id, filename, stored_path, content_type, size, uploaded_by, created_at) "
        "VALUES (?, ?, ?, NULL, ?, ?, ?)",
        (task_id, filename, stored_path, size, uploaded_by, created_at),
    )
    _kb._append_event(conn, task_id, "attached", {"filename": filename, "size": size, "by": uploaded_by})

def _unique_attachment_path(directory: Path, filename: str, used: set[Path]) -> Path:
    """Return a non-conflicting path under ``directory`` for ``filename``."""
    safe_name = Path(filename).name or "artifact"
    stem, suffix = Path(safe_name).stem or "artifact", Path(safe_name).suffix
    candidate = directory / safe_name
    idx = 1
    while candidate in used or candidate.exists():
        candidate = directory / f"{stem}_{idx}{suffix}"
        idx += 1
    return candidate

def edit_completed_task_result(
    conn: sqlite3.Connection, task_id: str, *, result: str, summary: Optional[str] = None,
    metadata: Optional[dict] = None,
) -> bool:
    """Backfill the user-visible result for an already completed task."""
    if isinstance(metadata, dict) and (
        "lifecycle" in metadata
        or "lifecycle_routing" in metadata
        or any(key in metadata for key in _kb.HANDOFF_KEYS)
    ):
        raise LifecycleEvidenceError(
            "completed result edits cannot change lifecycle evidence, routing, or handoff fields"
        )
    handoff_summary = summary if summary is not None else result
    with _kb.write_txn(conn):
        if _kb._task_status(conn, task_id) != "done":
            return False
        conn.execute("UPDATE tasks SET result = ? WHERE id = ?", (result, task_id))
        run = conn.execute(
            """
            SELECT id, metadata FROM task_runs
             WHERE task_id = ?
               AND outcome = 'completed'
             ORDER BY COALESCE(ended_at, started_at, 0) DESC, id DESC
             LIMIT 1
            """,
            (task_id,),
        ).fetchone()
        if run is None:
            run_id = _kb._synthesize_ended_run(
                conn, task_id, outcome="completed", summary=handoff_summary, metadata=metadata,
            )
        else:
            run_id = int(run["id"])
            conn.execute("UPDATE task_runs SET summary = ? WHERE id = ?", (handoff_summary, run_id))
            if metadata is not None:
                original_metadata = _kb._json_dict(_kb._row_get(run, "metadata"))
                merged_metadata = dict(original_metadata)
                merged_metadata.update(metadata)
                receipt = receipt_runtime_identity(original_metadata, metadata, run_id=run_id)
                if receipt is not None:
                    merged_metadata["runtime_identity"] = receipt
                conn.execute(
                    "UPDATE task_runs SET metadata = ? WHERE id = ?",
                    (json.dumps(merged_metadata, ensure_ascii=False), run_id),
                )
        _kb._append_event(
            conn, task_id, "edited",
            {
                "fields": ["result", "summary"] + (["metadata"] if metadata is not None else []),
                "result_len": len(result) if result else 0,
                "summary": _kb._first_line(handoff_summary, 400) or None,
            },
            run_id=run_id,
        )
    return True


def set_priority(
    conn: sqlite3.Connection, task_id: str, priority: int, *, board: Optional[str] = None,
) -> bool:
    """Reorder a card without revising its goal or disturbing its claim."""
    priority = int(priority)
    with _kb.write_txn(conn):
        cur = conn.execute(
            "UPDATE tasks SET priority = ?, version = COALESCE(version, 1) + 1 WHERE id = ?",
            (priority, task_id),
        )
        if cur.rowcount != 1:
            return False
        _kb._append_event(conn, task_id, "reprioritized", {"priority": priority})
    _kb.notify_task_updated(conn, task_id, ["priority"], board=board)
    return True


def edit_task(
    conn: sqlite3.Connection, task_id: str, *, title: Optional[str] = None,
    body: Optional[str] = None, priority: Optional[int] = None,
    result: Optional[str] = None, summary: Optional[str] = None,
    metadata: Optional[dict] = None, board: Optional[str] = None,
) -> bool:
    """Edit through the goal-revision boundary; result edits cannot rewrite evidence."""
    from hermes_cli.kanban_db_connect import composite_write_txn
    if all(value is None for value in (title, body, priority, result)):
        return False
    with composite_write_txn(conn):
        task = _kb.get_task(conn, task_id)
        if task is None or (result is not None and task.status != "done"):
            return False
        if title is not None or body is not None:
            _kb.update_task(
                conn, task_id, expected_version=task.version, reason="kanban edit",
                **{key: value for key, value in (("title", title), ("body", body)) if value is not None},
            )
        if priority is not None:
            set_priority(conn, task_id, priority, board=board)
        if result is not None:
            edit_completed_task_result(conn, task_id, result=result, summary=summary, metadata=metadata)
            _kb.notify_task_updated(
                conn, task_id, ["result", "summary"] + (["metadata"] if metadata is not None else []),
                board=board,
            )
    return True

def _review_request_refusal(
    conn: sqlite3.Connection,
    task_before: Any,
    typed_code: Optional[dict],
    reviewer: Optional[str],
) -> Optional[str]:
    """Typed-card refusals that make a review request inadmissible."""
    if (
        task_before
        and task_before.lifecycle_contract
        and task_before.lifecycle_contract.get("kind") in {"review", "validation"}
    ):
        return "typed review/validation cards complete with an explicit verdict"
    if typed_code and typed_code.get("review_mode") == "separate_card":
        return "separate-card code tasks complete implementation before dispatching the review card"
    if typed_code and reviewer is not None:
        requested_reviewer = _kb._canonical_assignee(reviewer)
        if requested_reviewer != typed_code.get("reviewer"):
            return "reviewer does not match the declared lifecycle reviewer"
    # A typed review run may not hand off as implementation: the phase rubric
    # (and the implementation evidence stamp below) only fit the implementation
    # phase, so a reviewer must submit a review verdict instead.
    #
    # That guard is about a run that is handing off, so it needs a live run. An idle
    # card can still report the review phase from a persisted verdict (its reviewer
    # refused and the card was returned to the queue); refusing there made the review
    # phase impossible to re-enter, so the same card could never be reviewed again.
    if (
        typed_code
        and typed_code.get("review_mode") == "same_card"
        and handoff_phase(conn, task_before) == "review"
        and task_before.current_run_id is not None
    ):
        return "same-card review runs must submit a review verdict"
    return None


def _stamp_review_metadata(
    conn: sqlite3.Connection,
    task_id: str,
    task_before: Any,
    metadata: Optional[dict],
    expected_run_id: Optional[int],
) -> tuple[Optional[dict], Optional[str]]:
    """Preflight implementation stamp outside the write transaction."""
    stamp_run_id = expected_run_id or (
        task_before.current_run_id if task_before else None
    )
    if stamp_run_id is not None:
        try:
            metadata = _kb._stamp_lifecycle_metadata(
                conn, task_id, metadata, phase="implementation",
                run_id=stamp_run_id, verdict=None,
            )
        except LifecycleEvidenceError as error:
            with _kb.write_txn(conn):
                _kb._append_event(
                    conn, task_id, "completion_blocked_lifecycle",
                    {"reason": str(error)}, run_id=expected_run_id,
                )
            return metadata, str(error)
    return metadata, None


def _same_card_live_review(
    conn: sqlite3.Connection, task_id: str, typed_code: Optional[dict],
) -> bool:
    """Whether a same-card review run is still live inside the write txn."""
    if not (typed_code and typed_code.get("review_mode") == "same_card"):
        return False
    current = _kb.get_task(conn, task_id)
    # Same rule as the preflight above: the verdict guard is about a run
    # handing off, so it needs a live run - not a phase left over on an idle card.
    # A row deleted between the two reads has no phase to compare, so it falls
    # through to the normal typed failure instead of raising.
    return (
        current is not None
        and current.current_run_id is not None
        and handoff_phase(conn, current) == "review"
    )


def _review_implementer(
    conn: sqlite3.Connection,
    task_id: str,
    trow: sqlite3.Row,
    reviewer: Optional[str],
) -> Optional[str]:
    """Resolve the profile the requested changes route back to."""
    implementer = None
    if trow["current_run_id"] is not None:
        arow = conn.execute(
            "SELECT profile FROM task_runs WHERE id = ?", (trow["current_run_id"],),
        ).fetchone()
        implementer = arow["profile"] if arow else None
    if implementer is None and trow["assignee"] != reviewer:
        implementer = trow["assignee"]
    if implementer is None:
        # An idle card can carry the reviewer as its assignee (that is what a
        # refused review leaves behind), so the implementer comes from the
        # candidate run that did the work.
        candidate_row = conn.execute(
            "SELECT r.profile FROM task_runs r JOIN tasks t ON t.candidate_run_id = r.id "
            "WHERE t.id = ?",
            (task_id,),
        ).fetchone()
        implementer = candidate_row["profile"] if candidate_row else None
    return implementer


def _drop_synthetic_run(
    conn: sqlite3.Connection, task_id: str, synthetic_run_id: Optional[int],
) -> None:
    """Remove a synthesized run when its transition did not land."""
    if synthetic_run_id is not None:
        conn.execute(
            "DELETE FROM task_runs WHERE id = ? AND task_id = ?",
            (synthetic_run_id, task_id),
        )


def _stamp_review_request_run(
    conn: sqlite3.Connection,
    task_id: str,
    metadata: Optional[dict],
    expected_run_id: Optional[int],
    trow: sqlite3.Row,
    summary: Optional[str],
) -> tuple[Optional[dict], Optional[int], Optional[str]]:
    """Prepare and stamp the implementation handoff inside the review write txn.

    Returns ``(metadata, synthetic_run_id, refusal_reason)``; a refusal
    deletes the synthetic run and records its blocking event.
    """
    try:
        metadata, _handoff = _kb._prepare_completion_handoff(
            conn, task_id, metadata, phase="implementation",
        )
    except (_kb.HandoffValidationError, _kb.CompletionContractError) as error:
        _kb._append_event(
            conn, task_id,
            "completion_blocked_handoff"
            if isinstance(error, _kb.HandoffValidationError) else "completion_blocked_contract",
            {"reason": error.reason}, run_id=expected_run_id,
        )
        return metadata, None, str(error)
    stamp_run_id = expected_run_id or trow["current_run_id"]
    if stamp_run_id is None:
        # A restored candidate keeps its own run: it is the launch that
        # holds the receipt, and synthesis here would replace it.
        stamp_run_id = restored_candidate_run(conn, task_id, metadata)
    synthetic_run_id: Optional[int] = None
    if stamp_run_id is None:
        synthetic_run_id = _kb._synthesize_ended_run(
            conn, task_id, outcome="review_requested", summary=summary, metadata=metadata,
        )
        stamp_run_id = synthetic_run_id
    try:
        metadata = _kb._stamp_lifecycle_metadata(
            conn, task_id, metadata, phase="implementation",
            run_id=stamp_run_id, verdict=None,
        )
    except LifecycleEvidenceError as error:
        _drop_synthetic_run(conn, task_id, synthetic_run_id)
        _kb._append_event(
            conn, task_id, "completion_blocked_lifecycle", {"reason": str(error)},
            run_id=expected_run_id,
        )
        return metadata, None, str(error)
    return metadata, synthetic_run_id, None


def _finish_review_request_run(
    conn: sqlite3.Connection,
    task_id: str,
    synthetic_run_id: Optional[int],
    summary: Optional[str],
    metadata: Optional[dict],
    implementer: Optional[str],
) -> Optional[int]:
    """Close the run the review request refers to, synthesizing when absent."""
    if synthetic_run_id is not None:
        _finish_synthetic_run(
            conn, task_id, synthetic_run_id,
            outcome="review_requested", summary=summary, metadata=metadata,
        )
        return synthetic_run_id
    return _kb._end_or_synthesize_run(
        conn, task_id, outcome="review_requested", status="review",
        summary=summary, metadata=metadata, synthesize=bool(summary or metadata),
        profile=implementer,
    )

def _re_review_reviewer(
    conn: sqlite3.Connection, task_id: str, reviewer: Optional[str],
) -> tuple[Optional[str], Optional[str]]:
    """Default a re-review to the latest ``changes_requested`` provenance."""
    if reviewer is not None:
        return reviewer, None
    provenance = _prior_reviewer(conn, task_id)
    if provenance is False:
        return None, (
            "re-review has no durable reviewer provenance (the "
            "latest changes_requested event is missing or "
            "malformed); pass reviewer= explicitly"
        )
    return provenance, None

def request_review(
    conn: sqlite3.Connection, task_id: str, *, summary: Optional[str] = None,
    metadata: Optional[dict] = None, reviewer: Optional[str] = None,
    expected_run_id: Optional[int] = None, force: bool = False, with_reason: bool = False,
):
    """``running``/``ready`` -> ``review``; never touches block recurrence accounting.

    Implementer and reviewer are recorded on the event so requested changes
    route back to the right profile; ``reviewer`` reassigns the task, and on
    re-review defaults to the latest ``changes_requested`` provenance. A live
    claim is only cleared with proof of ownership (``expected_run_id``) or
    ``force=True``. Returns ``bool``, or ``(ok, reason)`` with ``with_reason``.
    """

    def _ret(ok: bool, reason: Optional[str] = None):
        return (ok, reason) if with_reason else ok
    task_before = _kb.get_task(conn, task_id)
    typed_code = (
        task_before.lifecycle_contract
        if task_before and task_before.lifecycle_contract and task_before.lifecycle_contract.get("kind") == "code"
        else None
    )
    refusal = _review_request_refusal(conn, task_before, typed_code, reviewer)
    if refusal is not None:
        return _ret(False, refusal)
    if typed_code:
        reviewer = typed_code.get("reviewer")

    summary = _kb.redact_review_value(summary)
    metadata = _kb.redact_review_value(metadata)
    metadata = _merge_completion_prose_artifacts(conn, task_id, metadata, summary=summary, result=None)
    preflight_contract = _completion_contract_snapshot(conn, task_id)
    try:
        metadata, _handoff = _kb._prepare_completion_handoff(conn, task_id, metadata)
    except _kb.CompletionContractError as error:
        with _kb.write_txn(conn):
            _kb._append_event(
                conn,
                task_id,
                "completion_blocked_contract",
                {"reason": error.reason, "changed_files": error.changed_files},
            )
        raise
    except _kb.HandoffValidationError as error:
        with _kb.write_txn(conn):
            _kb._append_event(
                conn,
                task_id,
                "completion_blocked_handoff",
                {"reason": error.reason},
            )
        return _ret(False, str(error))
    if typed_code:
        metadata, stamp_refusal = _stamp_review_metadata(
            conn, task_id, task_before, metadata, expected_run_id,
        )
        if stamp_refusal is not None:
            return _ret(False, stamp_refusal)
    contract_err: Optional[_kb.CompletionContractError] = None
    synthetic_run_id: Optional[int] = None
    with _artifact_write_txn(conn) as staged_copies:
        # Re-read the card inside the txn: a review claim can land between the
        # preflight check above and the mutation below.
        if _same_card_live_review(conn, task_id, typed_code):
            return _ret(False, "same-card review runs must submit a review verdict")
        if _completion_contract_snapshot(conn, task_id) != preflight_contract:
            contract_err = _kb.CompletionContractError(
                task_id,
                "effective goal revision or dependent review/test graph changed while preparing review",
            )
            _kb._append_event(
                conn,
                task_id,
                "completion_blocked_contract",
                {"reason": contract_err.reason, "changed_files": contract_err.changed_files},
                run_id=expected_run_id,
            )
        else:
            if not _parents_satisfied(conn, task_id):
                return _ret(False, "parent dependencies are not satisfied")
            trow = conn.execute(
                "SELECT assignee, status, claim_lock, current_run_id, worker_pid, worker_started_at "
                "FROM tasks WHERE id = ?", (task_id,),
            ).fetchone()
            if trow is None:
                return _ret(False, "task not found")
            # Refuse to clear a live worker's claim without proof of ownership
            # (expected_run_id) or an explicit human override (force=True).
            if expected_run_id is None and not force and _kb._claim_is_live(trow):
                return _ret(
                    False, "task is running under a live claim; pass expected_run_id "
                    "(worker ownership) or force=True (explicit operator "
                    "override) instead of clearing the live run's claim",
                )
            reviewer, provenance_refusal = _re_review_reviewer(conn, task_id, reviewer)
            if provenance_refusal is not None:
                return _ret(False, provenance_refusal)
            reviewer = _kb._canonical_assignee(reviewer)
            implementer = _review_implementer(conn, task_id, trow, reviewer)
            if typed_code:
                metadata, synthetic_run_id, stamp_refusal = _stamp_review_request_run(
                    conn, task_id, metadata, expected_run_id, trow, summary,
                )
                if stamp_refusal is not None:
                    return _ret(False, stamp_refusal)

            assignee_sql = ", assignee = ?" if reviewer is not None else ""
            run_guard = "" if expected_run_id is None else " AND current_run_id = ?"
            params: tuple[Any, ...] = (
                *(() if reviewer is None else (reviewer,)),
                task_id,
                *((int(expected_run_id),) if expected_run_id is not None else ()),
            )
            acceptance_before = _capture_acceptance(conn, task_id)
            cur = conn.execute(
                """
                UPDATE tasks
                   SET status        = 'review',
                       claim_lock    = NULL,
                       claim_expires = NULL,
                       worker_pid    = NULL,
                       worker_started_at = NULL
                """ + assignee_sql + """
                 WHERE id = ?
                   AND status IN ('running', 'ready')
                """ + run_guard,
                params,
            )
            if cur.rowcount != 1:
                _drop_synthetic_run(conn, task_id, synthetic_run_id)
                return _ret(
                    False, "task is not in running/ready (or expected_run_id did not match the current run)",
                )
            if isinstance(metadata, dict):
                staged_copies.extend(_stage_completion_artifacts(
                    conn, task_id, metadata, int(time.time()), uploaded_by="kanban_request_review",
                ))
            run_id = _finish_review_request_run(
                conn, task_id, synthetic_run_id, summary, metadata, implementer,
            )
            lifecycle = metadata.get("lifecycle") if isinstance(metadata, dict) else None
            if isinstance(lifecycle, dict):
                conn.execute(
                    "UPDATE tasks SET candidate_run_id = ? WHERE id = ?",
                    (lifecycle.get("candidate_run_id"), task_id),
                )
            _kb._append_event(
                conn,
                task_id,
                "review_requested",
                {
                    "summary": _kb._first_line(summary, 400) or None,
                    "implementer": implementer,
                    "reviewer": reviewer,
                    "lifecycle": lifecycle,
                    **(
                        {"candidate_supersession": metadata["candidate_supersession"]}
                        if isinstance(metadata, dict) and "candidate_supersession" in metadata
                        else {}
                    ),
                    **({"artifacts": _cleaned_artifact_paths(metadata)} if _cleaned_artifact_paths(metadata) else {}),
                },
                run_id=run_id,
            )
            _emit_acceptance_changes(conn, acceptance_before, source_task_id=task_id)
    if contract_err is not None:
        raise contract_err
    return _ret(True)

