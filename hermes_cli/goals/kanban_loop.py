"""Kanban worker goal loop: drive a goal-mode kanban worker turn by turn until it finishes its card.

The effective card revision is the goal; the /goal judge (``hermes_cli.goals.manager.judge_goal``) grades each
turn, and the worker ends the loop itself through kanban_complete / kanban_block / review hand-off.
"""
from __future__ import annotations

import json
from typing import Any, Optional

from hermes_cli.goals.manager import (
    BLOCKED_VERDICTS, DEFAULT_MAX_TURNS, _JUDGE_RESPONSE_SNIPPET_CHARS, _truncate, judge_goal,
)

# ── Judge evidence (#37) ──
# Everything the judge is shown for one handoff, including the machine-readable
# fields a phase rubric asks about. Values are clipped individually, the
# metadata block has its own budget, and the prose is sized to what remains, so
# neither a fat value nor a long summary can push the revision or the executed
# checks out of the judge's prompt.

_JUDGE_EVIDENCE_VALUE_CHARS = 200
_JUDGE_EVIDENCE_BLOCK_CHARS = 1600
# Fields a phase rubric asks about directly, in render order; they stay ahead of
# arbitrary worker metadata so the budget cannot drop the revision or the checks.
_JUDGE_EVIDENCE_KEY_PRIORITY = (
    "base_sha", "head_sha", "reviewed_head_sha", "branch_name", "changed_files",
    "tests_run", "reviewer_checks", "review_outcome", "summary", "result",
)


def _bounded_evidence_value(value: Any) -> str:
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True, default=str)
    return text if len(text) <= _JUDGE_EVIDENCE_VALUE_CHARS else text[:_JUDGE_EVIDENCE_VALUE_CHARS] + "…"


def render_judge_evidence(
    prose: Optional[str] = None,
    *,
    verdict: Optional[str] = None,
    metadata: Optional[dict] = None,
) -> str:
    """Render one handoff's evidence for the goal judge.

    Phase rubrics ask *which* revision was inspected and *what* actually ran, and
    workers put exactly that in ``metadata`` (``base_sha``, ``head_sha``,
    ``changed_files``, ``reviewer_checks``, ``tests_run``). Sending only the prose
    makes a documented summary-plus-metadata handoff look evidence-free, so the
    machine-readable fields travel with it as bounded lines, ahead of prose that
    is clipped to what ``judge_goal``'s own response budget leaves. Callers pass
    already-redacted values.
    """
    block_lines: list[str] = []
    if verdict:
        block_lines.append(f"Submitted verdict: {verdict}")
    if isinstance(metadata, dict) and metadata:
        priority = [key for key in _JUDGE_EVIDENCE_KEY_PRIORITY if key in metadata]
        remainder = [key for key in sorted(metadata, key=str)
                     if key not in _JUDGE_EVIDENCE_KEY_PRIORITY]
        keys = [*priority, *remainder]
        budget = _JUDGE_EVIDENCE_BLOCK_CHARS - sum(len(line) + 1 for line in block_lines)
        lines: list[str] = []
        used = len("Handoff metadata:")
        for key in keys:
            line = f"- {key}: {_bounded_evidence_value(metadata[key])}"
            if lines and used + len(line) + 1 > budget:
                break
            lines.append(line)
            used += len(line) + 1
        if len(lines) < len(keys):
            lines.append(f"- … {len(keys) - len(lines)} further metadata keys omitted")
        block_lines.append("Handoff metadata:\n" + "\n".join(lines))
    block = "\n".join(block_lines)
    text = str(prose or "").strip()
    if not block:
        return text
    prose_budget = max(200, _JUDGE_RESPONSE_SNIPPET_CHARS - len(block) - 32)
    return "\n".join(part for part in (_truncate(text, prose_budget), block) if part)


def render_effective_goal(
    goal: Optional[dict[str, Any]],
    *,
    fallback_title: str = "",
    fallback_body: Optional[str] = None,
) -> str:
    """Render the persisted Kanban goal revision for judge prompts.

    Goal revisions are the authoritative contract. Keeping the revision
    metadata next to the title/body makes an explicit later authorization
    visible to every judge caller instead of silently falling back to the
    card's original opening post.
    """
    if not isinstance(goal, dict) or not isinstance(goal.get("title"), str):
        title = fallback_title or ""
        body = fallback_body or ""
        return "\n\n".join(part for part in (title, body) if part).strip()

    title = goal.get("title") or ""
    body = goal.get("body") or ""
    version = goal.get("version", goal.get("goal_version"))
    author = goal.get("author") or "unknown"
    timestamp = goal.get("timestamp", goal.get("created_at"))
    reason = goal.get("reason") or "unspecified"
    revision = (
        f"Effective Kanban goal revision: v{version} (authoritative)"
        f"\nRevision author: {author}"
    )
    if timestamp:
        revision += f"\nRevision timestamp: {timestamp}"
    revision += f"\nRevision reason (authoritative decision): {reason}"
    parts = [revision]
    if title:
        parts.append(f"Goal title:\n{title}")
    if body:
        parts.append(f"Goal body:\n{body}")
    return "\n\n".join(parts).strip()


def _goal_text_for_loop(goal_text: str, goal_text_fn=None) -> str:
    """Return the current goal, tolerating a transient DB read failure."""
    if goal_text_fn is None:
        return goal_text
    try:
        current = goal_text_fn()
    except Exception:  # health: allow BLE001 -- the goal loop falls back to the last good goal text on any transient read failure; the injected reader's failure modes are not enumerable
        return goal_text
    return (
        current.strip() if isinstance(current, str) and current.strip() else goal_text
    )


# Fed to a kanban goal-mode worker that hasn't completed/blocked its task yet: short, and points it
# back at the lifecycle contract (it already has the full task body).
KANBAN_GOAL_CONTINUATION_TEMPLATE = (
    "[Continuing toward this kanban task — judge says it is not done yet]\n"
    "Judge feedback: {reason}\n"
    "{phase_note}"
    "Take the next concrete step toward finishing this phase, then record the "
    "handoff: kanban_complete with a summary (typed review cards use "
    "verdict=APPROVE or REQUEST_CHANGES; typed validation cards use verdict=PASS "
    "or FAIL), or kanban_block with a reason if you need human input. For "
    "``kind=code`` implementation work, put direct ``base_sha`` and ``head_sha`` "
    "commit fields in the handoff ``metadata``. Completing a phase is not final "
    "acceptance: the board computes acceptance from fresh execution, review, and "
    "validation evidence. Do not stop without calling one of them."
)

# Judge says done but the worker never made a terminal board call
# (kanban_complete/kanban_request_review/kanban_block): one explicit nudge.
KANBAN_GOAL_FINALIZE_TEMPLATE = (
    "[The work looks complete, but the task is still open]\n"
    "Reason: {reason}\n"
    "{phase_note}"
    "{action}. For ``kind=code`` implementation work, put direct ``base_sha`` "
    "and ``head_sha`` commit fields in the handoff ``metadata``. Finishing a "
    "phase is not final acceptance — acceptance is a computed projection of fresh "
    "execution, review, and validation evidence. If something still blocks "
    "completion, call kanban_block with the reason instead."
)

# The terminal action a finalize nudge may recommend. ``kanban_request_review``
# belongs to implementation only: a review run submits a verdict instead.
_KANBAN_FINALIZE_ACTIONS = {
    "implementation": (
        "Call kanban_complete with a short summary, or kanban_request_review for a "
        "same-card review handoff"
    ),
    "review": (
        "Call kanban_complete with verdict=\"APPROVE\" or \"REQUEST_CHANGES\", or "
        "kanban_request_changes for same-card rework"
    ),
    "validation": "Call kanban_complete with verdict=\"PASS\" or \"FAIL\"",
}
_KANBAN_FINALIZE_DEFAULT_ACTION = "Call kanban_complete with a short summary"

# How each phase's handoff tools differ — the same-card vs separate-card split is
# the part workers get wrong (#37). Empty string for an unknown/absent phase.
_KANBAN_PHASE_NOTES = {
    "implementation": (
        "You are in the implementation phase: hand the candidate off with "
        "kanban_request_review (same-card review) or, for a separate review card, "
        "kanban_complete — carrying the immutable base/head revisions and your local "
        "verification. Do not claim independent review or tester validation; those "
        "belong to later phases.\n"
    ),
    "review": (
        "You are in the review phase: on a same-card code task return rework with "
        "kanban_request_changes(reason=..., metadata=...) naming the exact reviewed "
        "head and the actionable findings; on a separate review card call "
        "kanban_complete with verdict=\"REQUEST_CHANGES\", or verdict=\"APPROVE\" when "
        "the review passes. Never edit the candidate yourself and never run the "
        "tester's validation.\n"
    ),
    "validation": (
        "You are in the validation phase: record the executed validation with "
        "kanban_complete and verdict=\"PASS\" or \"FAIL\". An evidence-backed FAIL is a "
        "completed validation — it does not ask you to repair the candidate.\n"
    ),
}


# Worker-driven terminal task statuses → loop outcome. The card's own acceptance criteria are the
# goal; the worker already has the full task body, so these outcomes stop the loop cleanly.
_KANBAN_TERMINAL_STATUSES = {
    "done": ("completed_by_worker", "worker completed the task", "task {task_id} completed by worker after {turns} turn(s)"),
    "blocked": ("blocked_by_worker", "worker blocked the task", "task {task_id} blocked by worker after {turns} turn(s)"),
    # kanban_request_review is a legitimate terminator: implementation done, awaiting a reviewer.
    "review": ("review_requested_by_worker", "worker requested review", "task {task_id} handed off for review by worker after {turns} turn(s)"),
    "validation": ("validation_requested_by_worker", "worker requested validation", "task {task_id} handed off for validation by worker after {turns} turn(s)"),
    "changes_requested": ("changes_requested_by_reviewer", "reviewer requested changes", "reviewer returned task {task_id} for changes after {turns} turn(s)"),
}


def run_kanban_goal_loop(
    *,
    task_id: str,
    goal_text: str,
    run_turn,
    task_status_fn,
    block_fn,
    max_turns: int = DEFAULT_MAX_TURNS,
    first_response: str = "",
    log=None,
    goal_text_fn=None,
    phase: Optional[str] = None,
) -> dict[str, Any]:
    """Drive a kanban worker through a Ralph-style goal loop.

    The dispatcher may provide ``goal_text_fn`` when goal revisions can land
    while the worker is running. Each judge call then reads the current
    effective revision; the original ``goal_text`` remains the fallback for
    older callers and transient board-read failures.

    ``phase`` (a Kanban lifecycle phase) judges only that phase, so a
    finished implementation handoff is not rejected for missing review or
    validation evidence it cannot produce yet. Non-Kanban callers leave it None.

    Each iteration: stop if the worker already terminated the task (``kanban_complete`` /
    ``kanban_block`` / review hand-off); otherwise judge the latest response against the effective
    card goal and feed a continuation or finalize nudge. A WAIT verdict is treated as CONTINUE
    (workers finish via kanban tools, not by parking).
    """

    def _log(msg: str) -> None:
        if log is not None:
            try:
                log(msg)
            except Exception:
                pass

    def _block(message: str) -> None:
        try:
            block_fn(message)
        except Exception as exc:
            _log(f"kanban goal loop: block_fn failed ({exc})")

    def _result(outcome: str, reason: str) -> dict[str, Any]:
        return {"outcome": outcome, "turns_used": turns_used, "reason": reason}

    max_turns = int(max_turns or DEFAULT_MAX_TURNS)
    if max_turns < 1:
        max_turns = DEFAULT_MAX_TURNS

    last_response = first_response or ""
    turns_used = 1   # the first turn already consumed one unit of budget
    nudged_to_finalize = False

    while True:
        try:
            status = task_status_fn()
        except Exception as exc:
            _log(f"kanban goal loop: status check failed ({exc}); stopping")
            return _result("stopped", "status check failed")

        terminal = _KANBAN_TERMINAL_STATUSES.get(status)
        if terminal is not None:
            outcome, reason, log_fmt = terminal
            _log("kanban goal loop: " + log_fmt.format(task_id=task_id, turns=turns_used))
            return _result(outcome, reason)
        if status not in ("running", "ready"):
            # Reclaimed / archived / unexpected — let the dispatcher own it.
            _log(f"kanban goal loop: task {task_id} status={status!r}; stopping")
            return _result("stopped", f"status={status}")

        # Judge this lifecycle phase against the current effective goal. The
        # between-turn call needs its own relay affinity outside the agent turn.
        from agent.portal_tags import get_affinity_scope, reset_affinity_scope, set_affinity_scope
        current_goal = _goal_text_for_loop(goal_text, goal_text_fn)
        affinity_token = None if get_affinity_scope() else set_affinity_scope(f"kanban:{task_id}")
        try:
            verdict, reason, _parse_failed, _wait, _transport_failed = judge_goal(
                current_goal, last_response, phase=phase
            )
        finally:
            if affinity_token is not None:
                reset_affinity_scope(affinity_token)
        if _transport_failed:
            _log(f"kanban goal loop: judge transport failed on turn {turns_used}; stopping")
            return _result("stopped", "judge transport failure")
        if verdict == "wait":
            verdict = "continue"
        _log(f"kanban goal loop: turn {turns_used}/{max_turns} verdict={verdict} reason={_truncate(reason, 120)}")

        if verdict in BLOCKED_VERDICTS:
            # Unachievable, or waiting on a user a headless worker lacks, is NOT done: block the card with
            # the judge's reason now instead of re-poking it, and never let it land in done (#100954).
            _log(f"kanban goal loop: task {task_id} judged unachievable; blocking")
            _block(f"Goal-mode judge ruled the goal unachievable: {reason}")
            return _result("blocked_unachievable", f"judge verdict blocked: {reason}")

        if verdict == "done":
            if nudged_to_finalize:
                # Already asked once to call kanban_complete — block for review rather than spin.
                _log(f"kanban goal loop: task {task_id} judged done but worker won't finalize; blocking")
                _block(
                    f"Goal-mode worker's output looked complete but it never "
                    f"called kanban_complete after a finalize nudge ({reason})."
                )
                return _result("blocked_budget", "judged done, never finalized")
            prompt = KANBAN_GOAL_FINALIZE_TEMPLATE.format(
                reason=_truncate(reason, 400),
                phase_note=_KANBAN_PHASE_NOTES.get(phase, ""),
                action=_KANBAN_FINALIZE_ACTIONS.get(phase, _KANBAN_FINALIZE_DEFAULT_ACTION),
            )
            nudged_to_finalize = True
        else:
            prompt = KANBAN_GOAL_CONTINUATION_TEMPLATE.format(
                reason=_truncate(reason, 400), phase_note=_KANBAN_PHASE_NOTES.get(phase, ""))

        # Budget check BEFORE spending another turn.
        if turns_used >= max_turns:
            _log(f"kanban goal loop: task {task_id} exhausted {turns_used}/{max_turns} turns; blocking")
            _block(
                f"Goal-mode worker exhausted its turn budget "
                f"({turns_used}/{max_turns}) without completing the task. "
                f"Last judge verdict: {_truncate(reason, 300)}"
            )
            return _result("blocked_budget", "turn budget exhausted")

        try:
            result = run_turn(prompt)
            if isinstance(result, dict):
                last_response = result.get("response", "") or ""
                failed = bool(result.get("failed", False))
                failure_reason = result.get("failure_reason") or "unknown"
            else:
                # backward compatibility: assume it's a string
                last_response = result or ""
                failed = False
                failure_reason = None
        except Exception as exc:
            _log(f"kanban goal loop: run_turn failed ({exc}); stopping")
            return _result("stopped", f"run_turn error: {type(exc).__name__}")
        if failed:
            _log(f"kanban goal loop: worker failed on turn {turns_used} (reason={failure_reason}); stopping")
            return _result("stopped", f"worker failed: {failure_reason}")
        turns_used += 1


__all__ = [
    "KANBAN_GOAL_CONTINUATION_TEMPLATE", "KANBAN_GOAL_FINALIZE_TEMPLATE",
    "render_effective_goal", "render_judge_evidence", "run_kanban_goal_loop",
]
