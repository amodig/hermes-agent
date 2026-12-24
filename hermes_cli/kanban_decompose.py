"""Kanban decomposer — fan a triage task out into a graph of child tasks.

Invoked by ``hermes kanban decompose [task_id | --all]`` and the gateway
dispatcher's auto-decompose path. Reads the profile roster (with
descriptions), asks the auxiliary LLM for a task graph in JSON, then
atomically creates the children, links them under the root, and flips the
root ``triage -> todo``. The root stays alive as parent of every leaf child so
it wakes back up when the graph completes and its assignee (the orchestrator
profile) can judge completion and add more work.

Mirrors ``kanban_specify`` (lazy aux import, lenient parse, never raises on
expected failures). ``fanout=false`` collapses to the ``specify`` behaviour
(tighten + promote, no children), making ``decompose`` a strict superset.
Unknown assignees are rewritten to ``default_assignee`` — a child NEVER ends
up with ``assignee=None``.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Optional

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import profiles as profiles_mod
from hermes_cli.kanban_lifecycle import normalize_contract
from hermes_cli.kanban_specify import (
    _call_aux, _extract_json_blob, _load_triage_task, _task_prompt_fields, _title_body, _truncate,
)
from hermes_cli.kanban_specify import _profile_author as _specify_author

logger = logging.getLogger(__name__)


_SYSTEM_PROMPT = """You are the Kanban decomposer for the Hermes Agent board.

A user dropped a rough idea into the Triage column. Your job is to break it
into a small graph of concrete child tasks and route each one to the best-
matching profile from the available roster.

You will be given:
  - The original task title and body
  - The list of available profiles (each with name + description)
  - The fallback "default_assignee" used when no profile fits

Output a single JSON object with this exact shape:

  {
    "fanout": true,
    "rationale": "<one sentence on why this decomposition>",
    "tasks": [
      {
        "title": "<concrete task title, imperative voice, <= 80 chars>",
        "body":  "<detailed spec for the worker on this child task>",
        "assignee": "<profile name from the roster, or null for default>",
        "parents": [<int>, ...],
        "lifecycle_contract": {
          "kind": "general"
        }
      },
      ...
    ]
  }

Rules:
  - "parents" is a list of INDICES (0-based) into this same "tasks" list,
    expressing actual data dependencies. Tasks with no parents run in
    PARALLEL. Tasks with parents wait until every parent completes.
  - Prefer parallelism. If two tasks can be done independently, give
    them no parents so the dispatcher fans them out at once.
  - Use 2-6 tasks for normal work. Don't create 20 tiny tasks. Don't
    cram everything into 1 task.
  - Pick assignees from the roster by matching the task to the profile's
    DESCRIPTION (not just the name). When nothing matches well, use null
    and the system will route to the default_assignee.
  - Omit "lifecycle_contract" for ordinary work, which defaults to general.
  - A code child may declare kind=code with review_mode, reviewer, and
    validation_required. Review/validation children must declare kind=review or
    kind=validation plus candidate_task_index pointing to the implementation
    child; task ids do not exist until this graph is committed.
  - Each child task body is what a fresh worker will read with no other
    context — be specific about goal, approach, and acceptance criteria.

When the task is genuinely a single unit of work (no useful decomposition),
return:

  {
    "fanout": false,
    "rationale": "<one sentence>",
    "title": "<tightened title>",
    "body":  "<concrete spec for a single worker>",
    "assignee": "<profile name from the roster, or null for default>"
  }

In that case the task stays as one work item, just with a tightened spec and
a concrete assignee. If no profile fits, use null and the system will route to
the default_assignee.

No preamble, no closing remarks, no code fences. Output only the JSON object.
"""


_USER_TEMPLATE = """Task id: {task_id}
Title: {title}
Body:
{body}

Prior task purpose and graph/history (authoritative; do not recreate work
already represented here):
{context}

Available profiles (assignees you may pick from):
{roster}

Default assignee (used when no profile fits a task): {default_assignee}
"""


_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.MULTILINE)


@dataclass
class DecomposeOutcome:
    """Result of decomposing a single triage task."""

    task_id: str
    ok: bool
    reason: str = ""
    fanout: bool = False
    child_ids: list[str] | None = None
    new_title: Optional[str] = None


def _profile_author() -> str:
    """Mirror of ``hermes_cli.kanban._profile_author``."""
    return _specify_author("decomposer")


def _resolve_profile_from_cfg(cfg: dict, key: str, *, fallback: Optional[str] = None) -> str:
    """``kanban.<key>`` if it names an existing profile, else ``fallback``
    (the root task's own assignee) if that does, else the active default
    profile — so a task is never stranded for lack of an owner.
    ``orchestrator_profile`` owns the root after fan-out; ``default_assignee``
    catches children the decomposer can't route.

    The root's assignee sits before the active profile because the decomposer
    runs inside whatever profile hosts the dispatcher — an operator's
    credential-less incognito profile, say — and that profile must never
    silently become the owner of work the card was assigned away from (#114294).
    """
    kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
    explicit = (kanban_cfg.get(key) or "").strip()
    for candidate in (explicit, (fallback or "").strip()):
        if candidate:
            try:
                if profiles_mod.profile_exists(candidate):
                    return candidate
            except Exception:
                pass
    try:
        return profiles_mod.get_active_profile_name() or "default"
    except Exception:
        return "default"


def _build_roster() -> tuple[list[dict], set[str]]:
    """``(roster_for_prompt, valid_assignee_names)``; entries are
    ``{name, description, has_description}``."""
    try:
        all_profiles = profiles_mod.list_profiles()
    except Exception as exc:
        logger.warning("decompose: failed to list profiles: %s", exc)
        return [], set()
    roster = []
    for p in all_profiles:
        desc = (p.description or "").strip()
        roster.append({
            "name": p.name,
            "description": desc or f"(no description; profile named {p.name!r})",
            "has_description": bool(desc),
        })
    return roster, {p.name for p in all_profiles}


def _format_roster(roster: list[dict]) -> str:
    if not roster:
        return "  (no profiles installed — decomposer cannot route work)"
    return "\n".join(
        f"  - {entry['name']}{'' if entry['has_description'] else ' ⚠ undescribed'}: {entry['description']}"
        for entry in roster
    )


def _normalize_assignee_choice(assignee: object, *, default_assignee: str, valid_names: set[str]) -> str:
    """A valid assignee, else ``default_assignee`` — promoted work is never
    left unassigned."""
    if not isinstance(assignee, str) or not assignee.strip():
        return default_assignee
    chosen = assignee.strip()
    return chosen if chosen in valid_names else default_assignee


@dataclass
class _Routing:
    """Config-derived routing context for one decomposition."""

    orchestrator: str
    default_assignee: str
    auto_promote: bool
    roster: list[dict]
    valid_names: set[str]


def _load_routing(*, root_assignee: Optional[str] = None) -> _Routing:
    from hermes_cli.config import load_config_readonly
    try:
        cfg = load_config_readonly()
    except Exception:  # decompose_task promises ok=False, never a raise, on config trouble
        cfg = {}
    kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
    roster, valid_names = _build_roster()
    return _Routing(
        orchestrator=_resolve_profile_from_cfg(cfg, "orchestrator_profile", fallback=root_assignee),
        default_assignee=_resolve_profile_from_cfg(cfg, "default_assignee", fallback=root_assignee),
        auto_promote=bool(kanban_cfg.get("auto_promote_children", True)),
        roster=roster,
        valid_names=valid_names,
    )


def _apply_single(
    task: kb.Task,
    parsed: dict,
    routing: _Routing,
    author: str,
    *,
    expected_goal_revision_id: Optional[int],
    expected_goal_revision_version: Optional[int],
) -> DecomposeOutcome:
    """``fanout=false``: single-task spec promotion (same effect as specify)."""
    title_val, body_val = _title_body(parsed)
    assignee_val = None
    if not task.assignee:
        assignee_val = _normalize_assignee_choice(
            parsed.get("assignee"), default_assignee=routing.default_assignee, valid_names=routing.valid_names,
        )
    if title_val is None and body_val is None:
        return DecomposeOutcome(task.id, False, "decomposer returned fanout=false with no title/body")
    try:
        with kbc.connect_closing() as conn:
            ok = kb.specify_triage_task(
                conn,
                task.id,
                title=title_val,
                body=body_val,
                assignee=assignee_val,
                author=author,
                expected_goal_revision_id=expected_goal_revision_id,
                expected_goal_revision_version=expected_goal_revision_version,
            )
    except kb.GoalRevisionConflict as exc:
        return DecomposeOutcome(task.id, False, str(exc))
    except ValueError as exc:
        return DecomposeOutcome(task.id, False, f"DB rejected task: {exc}")
    if not ok:
        return DecomposeOutcome(task.id, False, "task moved out of triage before promotion")
    return DecomposeOutcome(task.id, True, "single task (no fanout)", fanout=False, new_title=title_val)


def _clean_children(task_id: str, raw_tasks: list, routing: _Routing) -> tuple[list[dict], str]:
    """Validate/normalise the LLM's ``tasks`` list; ``(children, "")`` or ``([], reason)``.
    Unknown assignees route to the default; never assignee=None."""
    children: list[dict] = []
    for idx, entry in enumerate(raw_tasks):
        if not isinstance(entry, dict):
            return [], f"tasks[{idx}] is not an object"
        title = entry.get("title")
        if not isinstance(title, str) or not title.strip():
            return [], f"tasks[{idx}].title is missing or empty"
        body = entry.get("body")
        assignee = entry.get("assignee")
        chosen = _normalize_assignee_choice(
            assignee, default_assignee=routing.default_assignee, valid_names=routing.valid_names,
        )
        parents = entry.get("parents") or []
        if not isinstance(parents, list):
            parents = []
        if isinstance(assignee, str) and assignee.strip() and assignee.strip() not in routing.valid_names:
            logger.info(
                "decompose: task %s child %d picked unknown assignee %r — "
                "routing to default_assignee %r",
                task_id, idx, assignee, routing.default_assignee,
            )
        lifecycle_contract = entry.get("lifecycle_contract")
        if lifecycle_contract is not None:
            if not isinstance(lifecycle_contract, dict):
                return [], f"tasks[{idx}].lifecycle_contract is not an object"
            lifecycle_contract = dict(lifecycle_contract)
            kind = str(lifecycle_contract.get("kind") or "").strip().casefold()
            if kind in {"review", "validation"}:
                candidate_index = lifecycle_contract.pop("candidate_task_index", None)
                if (
                    isinstance(candidate_index, bool)
                    or not isinstance(candidate_index, int)
                    or not 0 <= candidate_index < len(raw_tasks)
                    or candidate_index == idx
                    or set(lifecycle_contract) != {"kind"}
                ):
                    return [], f"tasks[{idx}].lifecycle_contract has an invalid candidate_task_index"
                lifecycle_contract["kind"] = kind
                lifecycle_contract["candidate_task_index"] = candidate_index
            else:
                try:
                    lifecycle_contract = normalize_contract(lifecycle_contract, default_on_none=True)
                except ValueError as exc:
                    return [], f"tasks[{idx}].lifecycle_contract is invalid: {exc}"
        children.append({
            "title": title.strip()[:200],
            "body": body.strip() if isinstance(body, str) else "",
            "assignee": chosen,
            "lifecycle_contract": lifecycle_contract,
            # Drop non-int, out-of-range and self parent indices.
            "parents": [p for p in parents if isinstance(p, int) and 0 <= p < len(raw_tasks) and p != idx],
        })
    return children, ""


def _apply_fanout(
    task_id: str,
    parsed: dict,
    routing: _Routing,
    author: str,
    *,
    expected_goal_revision_id: Optional[int],
    expected_goal_revision_version: Optional[int],
) -> DecomposeOutcome:
    raw_tasks = parsed.get("tasks") or []
    if not isinstance(raw_tasks, list) or not raw_tasks:
        return DecomposeOutcome(task_id, False, "decomposer returned fanout=true with empty tasks list")
    children, reason = _clean_children(task_id, raw_tasks, routing)
    if reason:
        return DecomposeOutcome(task_id, False, reason)
    try:
        with kbc.connect_closing() as conn:
            prior_proposal = conn.execute(
                "SELECT id FROM task_events "
                "WHERE task_id = ? AND kind = 'decompose_proposed' "
                "ORDER BY id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            prior_proposal_id = int(prior_proposal["id"]) if prior_proposal else 0
            child_ids = kb.decompose_triage_task(
                conn,
                task_id,
                root_assignee=routing.orchestrator,
                children=children,
                author=author,
                auto_promote=routing.auto_promote,
                expected_goal_revision_id=expected_goal_revision_id,
                expected_goal_revision_version=expected_goal_revision_version,
            )
            if child_ids is None:
                proposals = [
                    event
                    for event in kb.list_events(conn, task_id)
                    if event.kind == "decompose_proposed"
                    and event.id > prior_proposal_id
                ]
                if proposals:
                    payload = proposals[-1].payload or {}
                    proposal_reason = payload.get("reason")
                    if (
                        payload.get("mutation") is False
                        and isinstance(proposal_reason, str)
                        and "goal revision" in proposal_reason.lower()
                    ):
                        return DecomposeOutcome(task_id, False, proposal_reason)
    except kb.GoalRevisionConflict as exc:
        return DecomposeOutcome(task_id, False, str(exc))
    except ValueError as exc:
        return DecomposeOutcome(task_id, False, f"DB rejected graph: {exc}")
    except Exception as exc:
        logger.exception("decompose: DB error on task %s", task_id)
        return DecomposeOutcome(task_id, False, f"DB error: {type(exc).__name__}")
    if child_ids is None:
        return DecomposeOutcome(task_id, False, "task already decomposed or moved out of triage")
    return DecomposeOutcome(
        task_id, True, f"decomposed into {len(child_ids)} children", fanout=True, child_ids=child_ids,
    )


def decompose_task(
    task_id: str,
    *,
    author: Optional[str] = None,
    timeout: Optional[int] = None,
) -> DecomposeOutcome:
    """Decompose a triage task into a graph of child tasks. Expected failures
    (not in triage, no aux client, API error, malformed/empty reply) surface
    as ``ok=False``."""
    task, reason = _load_triage_task(task_id)
    if task is None:
        return DecomposeOutcome(task_id, False, reason)
    with kbc.connect_closing() as conn:
        context = kb.task_decomposition_context(conn, task_id)
        effective_goal = kb.get_effective_goal(conn, task_id)
    if context.get("latest_block_kind") == "capability":
        return DecomposeOutcome(
            task_id, False, "operational capability block is not a decomposition signal"
        )
    if context.get("nontrivial_graph"):
        with kbc.connect_closing() as conn:
            recorded = kb.record_decompose_proposal(
                conn,
                task_id,
                author=author,
                reason="existing implementation/review/test graph",
            )
        return DecomposeOutcome(
            task_id,
            False,
            "existing task graph; proposal recorded without mutation"
            if recorded
            else "existing task graph; proposal already recorded for this state",
        )

    prompt_fields = _task_prompt_fields(task)
    if isinstance(effective_goal, dict):
        prompt_fields["title"] = _truncate(str(effective_goal.get("title") or ""), 400)
        prompt_fields["body"] = _truncate(
            str(effective_goal.get("body") or "(no body)"), 4000
        )
    expected_goal_revision_id = context.get("goal_revision_id")
    expected_goal_revision_version = context.get("goal_revision_version")

    routing = _load_routing(root_assignee=task.assignee)
    raw, reason = _call_aux(
        "decompose", task_id, aux_task="kanban_decomposer", system=_SYSTEM_PROMPT,
        user=_USER_TEMPLATE.format(
            **prompt_fields,
            context=_truncate(
                json.dumps(context, ensure_ascii=False, sort_keys=True), 12000
            ),
            roster=_format_roster(routing.roster),
            default_assignee=routing.default_assignee,
        ),
        max_tokens=4000, timeout=timeout or 180, log=logger,
    )
    if raw is None:
        return DecomposeOutcome(task_id, False, reason)

    parsed = _extract_json_blob(raw, _FENCE_RE)
    if parsed is None:
        return DecomposeOutcome(task_id, False, "LLM returned malformed JSON")

    audit_author = author or _profile_author()
    if not parsed.get("fanout"):
        return _apply_single(
            task,
            parsed,
            routing,
            audit_author,
            expected_goal_revision_id=expected_goal_revision_id,
            expected_goal_revision_version=expected_goal_revision_version,
        )
    return _apply_fanout(
        task_id,
        parsed,
        routing,
        audit_author,
        expected_goal_revision_id=expected_goal_revision_id,
        expected_goal_revision_version=expected_goal_revision_version,
    )


def list_triage_ids(*, tenant: Optional[str] = None) -> list[str]:
    """Return task ids currently in the triage column."""
    with kbc.connect_closing() as conn:
        rows = kb.list_tasks(conn, status="triage", tenant=tenant, limit=1000)
    return [row.id for row in rows]
