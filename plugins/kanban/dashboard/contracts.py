"""Request models, attribution and HTTP error mapping for the Kanban dashboard."""
from __future__ import annotations

import getpass
import sqlite3
from contextlib import contextmanager
from functools import partial
from typing import Any, Callable, Iterator, Optional

from fastapi import HTTPException, Request, WebSocket
from pydantic import BaseModel, Field


# --- Attribution ------------------------------------------------------------

#: Login providers whose Session is a shared credential rather than a person
#: (``plugins/dashboard_auth/session_token``: ``HERMES_DASHBOARD_SESSION_TOKEN``).
_NON_PERSON_LOGIN_PROVIDERS = frozenset({"session-token"})


def _dashboard_author(request: Request, client_author: Optional[str] = None) -> str:
    """Author for a write made through the dashboard API.

    A verified login wins over any client-supplied name: the dashboard auth
    middleware puts the provider-verified ``Session`` on ``request.state.session``
    for every authenticated request, and its display name / user id come
    from the identity provider, not from the browser — so a shared self-hosted
    dashboard can attribute comments, uploads and new tasks to whoever actually
    signed in, and a client cannot spoof another user by sending a different
    ``author``. Loopback mode (``auth_required`` False) has no interactive
    identity: there the client-supplied name is kept as today, and a write that
    names nobody is the person signed in to the machine hosting the board, so a
    human's note never reads as an app label such as ``dashboard``. The deployment
    session token's ``Session`` names a shared credential, not a person, so a caller
    on it is treated like loopback.
    """
    session = getattr(request.state, "session", None)
    if session is not None and getattr(session, "provider", "") not in _NON_PERSON_LOGIN_PROVIDERS:
        # Comments are worker task context sent to model providers: never an email address.
        # Self-hosted OIDC falls back to the email for display_name, so strip any to its local part.
        for attr in ("display_name", "user_id"):
            value = str(getattr(session, attr, "") or "").strip().partition("@")[0].strip()
            if value:
                return value
    return (client_author or "").strip() or _host_user() or "dashboard"


def _host_user() -> str:
    """The OS account running this gateway, or ``""`` when it has no name (a bare container uid)."""
    try:
        return getpass.getuser().strip()
    except (KeyError, OSError):
        return ""


def _require(getter: Callable, conn: sqlite3.Connection, ident, label: str):
    obj = getter(conn, ident)
    if obj is None:
        raise HTTPException(status_code=404, detail=f"{label} {ident} not found")
    return obj


def _require_ok(ok: bool) -> None:
    """404 when a kanban_db mutator reports the task vanished mid-request."""
    if not ok:
        raise HTTPException(status_code=404, detail="task not found")


def _conflict(detail: str) -> HTTPException:
    return HTTPException(status_code=409, detail=detail)


@contextmanager
def _map_errors(status: int, *types: type[BaseException]) -> Iterator[None]:
    """Map the given exception types to ``HTTPException(status, str(exc))``."""
    try:
        yield
    except types as e:
        raise HTTPException(status_code=status, detail=str(e))


_value_error_400 = partial(_map_errors, 400, ValueError)  # domain-layer validation refusals


@contextmanager
def _errors_to_500(prefix: str) -> Iterator[None]:
    """Map any unexpected exception to ``500 "<prefix>: <exc>"``; HTTPExceptions pass through."""
    try:
        yield
    except HTTPException:
        raise
    except Exception as exc:  # health: allow BLE001 -- turn unexpected handler failures into HTTP 500 responses
        raise HTTPException(status_code=500, detail=f"{prefix}: {exc}")


class CreateTaskBody(BaseModel):
    title: str
    body: Optional[str] = None
    assignee: Optional[str] = None
    tenant: Optional[str] = None
    priority: int = 0
    workspace_kind: Optional[str] = None  # None = scratch, or the board project's worktree when scoped
    workspace_path: Optional[str] = None
    parents: list[str] = Field(default_factory=list)
    triage: bool = False
    idempotency_key: Optional[str] = None
    max_runtime_seconds: Optional[int] = None
    skills: Optional[list[str]] = None
    goal_mode: bool = False
    goal_max_turns: Optional[int] = None
    model_override: Optional[str] = None
    provider_override: Optional[str] = None
    reasoning_effort: Optional[str] = None
    lifecycle_contract: Optional[dict] = None
    project_id: Optional[str] = None  # None inherits the board's scoped project (if any)


class UpdateTaskBody(BaseModel):
    status: Optional[str] = None
    assignee: Optional[str] = None
    priority: Optional[int] = None
    title: Optional[str] = None
    body: Optional[str] = None
    result: Optional[str] = None
    block_reason: Optional[str] = None
    # Handoff fields forwarded to complete_task on -> 'done' (parity with ``hermes kanban complete``).
    summary: Optional[str] = None
    metadata: Optional[dict] = None
    verdict: Optional[str] = None
    lifecycle_contract: Optional[dict] = None
    expected_version: Optional[int] = None
    reason: Optional[str] = None
    # Same CAS requeue transitions as the CLI/tool. ``transition`` always means
    # "the user explicitly acknowledged this", so it never rides along with the
    # dashboard's default expected_version/reason.
    transition: Optional[str] = None
    # The PR URLs the operator is authorizing; required with a
    # ``continue_existing_pr`` transition and matched against the task.
    authorized_pr_urls: Optional[list[str]] = None
    # In a PATCH ``None`` means "field not sent", so ``clear_*=True`` is the explicit clear signal.
    # ``reasoning_effort="none"`` is a VALUE (thinking off); it is cleared separately so
    # dropping a model override doesn't silently reset the depth.
    model_override: Optional[str] = None
    provider_override: Optional[str] = None
    clear_model_override: bool = False
    reasoning_effort: Optional[str] = None
    clear_reasoning_effort: bool = False


class BulkTaskBody(BaseModel):
    ids: list[str]
    status: Optional[str] = None
    assignee: Optional[str] = None  # "" or None = unassign
    priority: Optional[int] = None
    archive: bool = False
    result: Optional[str] = None
    summary: Optional[str] = None
    metadata: Optional[dict] = None
    verdict: Optional[str] = None
    reclaim_first: bool = False
    # Same semantics as UpdateTaskBody.
    model_override: Optional[str] = None
    provider_override: Optional[str] = None
    clear_model_override: bool = False
    reasoning_effort: Optional[str] = None
    clear_reasoning_effort: bool = False


class CommentBody(BaseModel):
    body: str
    author: Optional[str] = None


class LinkBody(BaseModel):
    parent_id: str
    child_id: str
    requirement: Optional[str] = None
    expected_parent_version: Optional[int] = None
    expected_child_version: Optional[int] = None
    reason: Optional[str] = None


class TerminateRunBody(BaseModel):
    reason: Optional[str] = None


class ReclaimBody(BaseModel):
    reason: Optional[str] = None


class SpecifyBody(BaseModel):
    """Only the author is configurable; model + prompt come from
    ``auxiliary.triage_specifier`` in config.yaml, same as the CLI."""

    author: Optional[str] = None


class ReassignBody(BaseModel):
    profile: Optional[str] = None  # "" or None = unassign
    reclaim_first: bool = False
    reason: Optional[str] = None


class EstimateBody(BaseModel):
    title: str = ""
    body: Optional[str] = None


class CreateBoardBody(BaseModel):
    slug: str
    name: Optional[str] = None
    description: Optional[str] = None
    icon: Optional[str] = None
    color: Optional[str] = None
    default_workdir: Optional[str] = None
    # Project (id or slug) scoping the board: default_workdir mirrors its primary repo, tasks inherit it.
    project_id: Optional[str] = None
    # Agent whose projects.db holds project_id (any agent's, from GET /projects?all_agents=1); omitted =
    # the requesting agent's, unrecorded, as before.
    project_profile: Optional[str] = None
    switch: bool = False


class RenameBoardBody(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    icon: Optional[str] = None
    color: Optional[str] = None
    # For both fields: ``None`` = leave unchanged; "" = clear; value = validate/resolve + set.
    default_workdir: Optional[str] = None
    project_id: Optional[str] = None
    project_profile: Optional[str] = None  # owner of project_id (see CreateBoardBody)


# Board transfer exchanges filesystem PATHS, not bytes (same contract as profile export/import):
# clients run the native save/open dialog on the machine hosting the backend.

class ExportBoardBody(BaseModel):
    output: str = ""  # empty → staging path under the kanban root
    attachments: bool = True
    logs: bool = False


class ImportBoardBody(BaseModel):
    archive: str  # path to a board .tar.gz on the backend's filesystem
    slug: Optional[str] = None  # override the archive's slug; collisions auto-suffix
    switch: bool = False


def _board_display_kwargs(p: CreateBoardBody | RenameBoardBody) -> dict[str, Any]:
    """Display-metadata fields shared by create_board / write_board_metadata."""
    return {"name": p.name, "description": p.description, "icon": p.icon, "color": p.color}


class DescribeBody(BaseModel):
    description: Optional[str] = None  # explicit user-authored text


class DescribeAutoBody(BaseModel):
    overwrite: bool = False


class DecomposeBody(BaseModel):
    author: Optional[str] = None


class OrchestrationSettingsBody(BaseModel):
    orchestrator_profile: Optional[str] = None
    default_assignee: Optional[str] = None
    auto_decompose: Optional[bool] = None
    auto_promote_children: Optional[bool] = None


def _since_param(ws: WebSocket) -> Optional[int]:
    """The client's event cursor, or None when it sent none (or garbage).

    None starts the stream at the board's current tail. Only an explicit
    ``since`` replays history — including ``since=0``. A client that just
    opened the board already holds the snapshot; replaying every
    ``task_events`` row (200 per 300 ms) turned each open into a refetch storm.
    """
    raw = ws.query_params.get("since")
    if raw is None or not str(raw).strip():
        return None
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return None
