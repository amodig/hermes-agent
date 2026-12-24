"""Authenticated, read-only startup metadata for a dispatcher-owned worker.

The ONLY authority this module accepts is the dispatcher's final runtime grant,
retained after its native handshake or its sealed managed activation. Environment
values are cross-checked against that grant, never used as its source.

``worker_startup_snapshot`` reads this worker's own task/run/event rows through a
read-only SQLite connection at the exact board path the dispatcher pinned and
returns bounded location/identity metadata. It performs no lifecycle action — no
adoption, heartbeat, claim, repair, migration, generation sweep, Git, shell or
subprocess execution. The guarantee is no logical board write plus no lifecycle
side effect; a SQLite ``mode=ro`` reader can still interact with the board's
shared-memory/WAL sidecars, which is a filesystem effect, not a database write.
"""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import sys
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:  # runtime imports are lazy: this module must import cheaply
    from hermes_cli.kanban_runtime import RuntimeIdentity

#: The dispatcher-supplied grant fields this capability is allowed to consume.
_CONTEXT_FIELDS = frozenset({"task_id", "profile", "board", "workspace", "db_path"})

#: Environment that must still agree with the retained grant on every call.
_ENV_FIELDS = (
    ("HERMES_KANBAN_TASK", "task_id"),
    ("HERMES_PROFILE", "profile"),
    ("HERMES_KANBAN_BOARD", "board"),
    ("HERMES_KANBAN_WORKSPACE", "workspace"),
    ("HERMES_KANBAN_CLAIM_LOCK", "claim_lock"),
)

_MAX_SNAPSHOT_BYTES = 16 * 1024
_TASK_SQL = (
    "SELECT status, claim_lock, claim_expires, worker_pid, worker_started_at, "
    "current_run_id, assignee, workspace_path, workspace_kind, branch_name "
    "FROM tasks WHERE id = ?"
)
_RUN_SQL = (
    "SELECT id, task_id, profile, status, claim_lock, claim_expires, worker_pid, "
    "worker_started_at, started_at, ended_at, metadata "
    "FROM task_runs WHERE id = ? AND task_id = ?"
)
_SPAWN_SQL = (
    "SELECT payload FROM task_events "
    "WHERE task_id = ? AND run_id = ? AND kind = 'spawned' ORDER BY id"
)


class WorkerStartupUnavailable(RuntimeError):
    """This worker has no authenticated startup metadata to report.

    Raised for a missing/foreign grant, a process or board state that no longer
    matches it, and any board read that is absent, locked, corrupt or
    incompatible. Callers must treat it as a refusal, never as an empty result.
    """


@dataclass(frozen=True)
class WorkerGrantContext:
    """The retained dispatcher grant this process may report startup metadata for."""

    task_id: str
    profile: str
    board: str
    workspace: str
    db_path: str
    run_id: int
    preparation_id: str
    claim_lock: str
    runtime_identity: RuntimeIdentity
    #: Frozen explicit execution authority, when the dispatcher granted one.
    execution: Any = None
    #: Why the dispatcher withheld execution authority; descriptive, never authority.
    execution_refusal: Optional[str] = None
    # Exact public reservation receipt and one-way frame digest, never the adoption secret.
    dispatch: tuple[str, str] | None = None


_GRANT: Optional[WorkerGrantContext] = None

#: The only shape an execution-refusal code may take across the grant pipe.
_REFUSAL_CODE_MAX = 64


def _execution_refusal_field(grant: dict) -> Optional[str]:
    """The dispatcher's execution-refusal code from this frame.

    ``None`` means "a usable grant, no refusal". An explicit ``null`` is the
    dispatcher's normal frame: it always sends the field next to the authority it
    granted, so null beside a section is not a refusal and must not be read as one.
    A frame carrying neither field predates the diagnostic, so it reports
    ``execution_unavailable`` rather than inventing a configuration diagnosis. The
    value is descriptive only — it never widens what this process may execute.
    """
    section = grant.get("worker_execution")
    if "worker_execution_refusal" not in grant:
        return None if section is not None else "execution_unavailable"
    value = grant.get("worker_execution_refusal")
    if value is None:
        return None if section is not None else "execution_unavailable"
    if (
        not isinstance(value, str) or not value or len(value) > _REFUSAL_CODE_MAX
        or not value.isascii() or not value.islower() or not value[0].isalpha()
        or not value.replace("_", "").isalnum()
    ):
        raise WorkerStartupUnavailable("grant execution refusal is malformed")
    return value


def _require_text(value: Any, label: str, *, limit: int = 4096) -> str:
    if not isinstance(value, str):
        raise WorkerStartupUnavailable(f"grant {label} is missing")
    text = value.strip()
    if not text or "\x00" in text or len(text) > limit:
        raise WorkerStartupUnavailable(f"grant {label} is malformed")
    return text


def _require_path(value: Any, label: str, *, directory: bool) -> str:
    text = _require_text(value, label, limit=8192)
    if not os.path.isabs(text):
        raise WorkerStartupUnavailable(f"grant {label} is not absolute")
    exists = os.path.isdir(text) if directory else os.path.isfile(text)
    if not exists:
        raise WorkerStartupUnavailable(f"grant {label} does not exist")
    return text


def _retain_worker_grant(grant: dict, actual: RuntimeIdentity, *, dispatch=None) -> None:
    """Keep the dispatcher's final grant as this process's only startup authority.

    Called by the worker bootstrap AFTER its final identity checks and BEFORE it
    publishes ``HERMES_KANBAN_RUNTIME_GRANTED``. An identical repeat is a no-op; a
    different grant for an already-retained process is refused.
    """
    global _GRANT
    from hermes_cli.kanban_runtime import RuntimeIdentity, process_start_time

    if not isinstance(grant, dict) or grant.get("grant") is not True:
        raise WorkerStartupUnavailable("final runtime grant is required")
    if not isinstance(actual, RuntimeIdentity):
        raise WorkerStartupUnavailable("granted runtime identity is required")
    if not actual.generation or not actual.dependency_fingerprint:
        raise WorkerStartupUnavailable("granted runtime identity is not sealed")
    if actual.pid != os.getpid() or actual.start_time != process_start_time():
        raise WorkerStartupUnavailable("granted runtime identity is not this process")
    context = grant.get("worker_context")
    if not isinstance(context, dict) or set(context) != _CONTEXT_FIELDS:
        raise WorkerStartupUnavailable("grant worker context is missing")
    run_id = grant.get("run_id")
    if isinstance(run_id, bool) or not isinstance(run_id, int) or run_id <= 0:
        raise WorkerStartupUnavailable("grant run is missing")
    candidate = WorkerGrantContext(
        task_id=_require_text(context["task_id"], "task"),
        profile=_require_text(context["profile"], "profile"),
        board=_require_text(context["board"], "board"),
        workspace=_require_path(context["workspace"], "workspace", directory=True),
        db_path=_require_path(context["db_path"], "board path", directory=False),
        run_id=run_id,
        preparation_id=_require_text(grant.get("preparation_id"), "preparation"),
        claim_lock=_require_text(grant.get("claim_lock"), "claim lock"),
        runtime_identity=actual,
        dispatch=dispatch,
    )
    section = grant.get("worker_execution")
    refusal = _execution_refusal_field(grant)
    if section is not None:
        if refusal is not None:
            raise WorkerStartupUnavailable(
                "grant reports both execution authority and a refusal")
        from hermes_cli.worker_execution_common import WorkerExecutionError
        from hermes_cli.worker_execution_policy import parse_grant_section

        try:
            candidate = replace(candidate, execution=parse_grant_section(section, candidate))
        except WorkerExecutionError as exc:
            # Fail closed, not fatal: the bootstrap call site removes the capability
            # only for WorkerStartupUnavailable, and a worker that already owns its
            # run must lose the tools instead of crashing. The stable code is
            # descriptive; the underlying message can carry paths, so it stays out.
            raise WorkerStartupUnavailable(
                f"worker execution grant is not usable: {exc.code}") from exc
    if refusal is not None:
        candidate = replace(candidate, execution_refusal=refusal)
    if _GRANT is not None:
        if _GRANT == candidate:
            return
        raise WorkerStartupUnavailable("worker startup grant is already retained")
    _GRANT = candidate


def _retained_grant() -> WorkerGrantContext:
    grant = _GRANT
    if grant is None:
        raise WorkerStartupUnavailable("no runtime grant for this process")
    if grant.runtime_identity.pid != os.getpid():
        raise WorkerStartupUnavailable("retained grant belongs to another process")
    return grant


def worker_startup_available() -> bool:
    """Cheap catalog/check_fn availability; never opens a board or imports a runtime."""
    try:
        if not sys.platform.startswith("linux"):
            return False
        # Raises when this process holds no grant: that is the whole check.
        _retained_grant()
        from agent.delegation_context import is_dispatcher_owned_worker_context

        if not is_dispatcher_owned_worker_context():
            return False
        # The profile name is not authority: the dispatcher launches a task for
        # any profile that exists on the home, so a fixed role list would hide the
        # capability from supported workers. The authenticated grant is the
        # boundary, and ``_authorize`` re-checks it against the current process.
        return True
    except Exception:  # health: allow BLE001 -- unreadable startup authority must not enable execution
        return False


def _authorize() -> WorkerGrantContext:
    """Re-establish every grant condition; visibility is not authorization."""
    if not sys.platform.startswith("linux"):
        # The native macOS liveness path spawns ``ps``; refuse before any I/O.
        raise WorkerStartupUnavailable("worker startup inspection is Linux-only")
    grant = _retained_grant()
    if sys.modules.get("hermes_cli.kanban_runtime") is None:
        # A retained grant cannot exist without this module, so this is a defensive
        # refusal: never import a runtime on behalf of an unbound call.
        raise WorkerStartupUnavailable("worker runtime is not loaded")
    from hermes_cli.kanban_runtime import (
        assert_runtime_import_root,
        process_start_time,
        runtime_identity,
        same_runtime_identity,
    )

    if process_start_time() != grant.runtime_identity.start_time:
        raise WorkerStartupUnavailable("process start marker no longer matches the grant")
    frozen = runtime_identity()
    if not same_runtime_identity(grant.runtime_identity, frozen):
        raise WorkerStartupUnavailable("loaded runtime no longer matches the grant")
    try:
        assert_runtime_import_root(expected=grant.runtime_identity, identity=frozen)
    except Exception as exc:  # health: allow BLE001 -- a failed runtime probe must deny startup
        raise WorkerStartupUnavailable(f"loaded runtime is not the granted runtime: {exc}")
    from agent.delegation_context import is_delegated_child_process_context, is_dispatcher_owned_worker_context

    if is_delegated_child_process_context() or not is_dispatcher_owned_worker_context():
        raise WorkerStartupUnavailable("not a dispatcher-owned worker context")
    if os.environ.get("HERMES_KANBAN_RUNTIME_GRANTED") != "1":  # health: allow HX002 -- parent-to-child grant signal, not profile configuration
        raise WorkerStartupUnavailable("runtime grant flag is not set")
    if os.environ.get("HERMES_KANBAN_RUN_ID", "") != str(grant.run_id):
        raise WorkerStartupUnavailable("current run does not match the grant")
    for variable, field in _ENV_FIELDS:
        if os.environ.get(variable, "") != getattr(grant, field):
            raise WorkerStartupUnavailable(f"current {field} does not match the grant")
    return grant


def _open_board(path: str) -> sqlite3.Connection:
    """Open the pinned board read-only; never create, migrate, repair or retry."""
    try:
        connection = sqlite3.connect(
            Path(path).as_uri() + "?mode=ro", uri=True, timeout=2.0,
            isolation_level=None,
        )
    except sqlite3.Error as exc:
        raise WorkerStartupUnavailable(f"board is unavailable: {exc}")
    try:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        connection.execute("BEGIN")
    except sqlite3.Error as exc:
        connection.close()
        raise WorkerStartupUnavailable(f"board is unavailable: {exc}")
    return connection


def _same_existing_path(left: Any, right: str) -> bool:
    """True only for the same absolute, still-present workspace as the grant."""
    if not isinstance(left, str) or not left.strip() or not os.path.isabs(left.strip()):
        return False
    if os.path.abspath(left.strip()) != os.path.abspath(right):
        return False
    return os.path.isdir(right)


def _run_metadata(row: sqlite3.Row) -> dict:
    raw = row["metadata"]
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise WorkerStartupUnavailable(f"run metadata is malformed: {exc}")
    if not isinstance(parsed, dict):
        raise WorkerStartupUnavailable("run metadata is malformed")
    return parsed


def _spawn_receipt(connection: sqlite3.Connection, grant: WorkerGrantContext) -> str:
    """``verified`` only for a present identity-bearing receipt; else ``pending``.

    The retained grant plus the claim-time run metadata already authenticate this
    call, and the post-grant ``spawned`` record can lag or fail, so its absence is
    reported as pending rather than as a failure.
    """
    from hermes_cli.kanban_runtime import RuntimeIdentity, RuntimeIdentityError, same_runtime_identity

    receipts = []
    for row in connection.execute(_SPAWN_SQL, (grant.task_id, grant.run_id)):
        try:
            payload = json.loads(row["payload"] or "{}")
        except (TypeError, ValueError) as exc:
            raise WorkerStartupUnavailable(f"spawned receipt is malformed: {exc}")
        if not isinstance(payload, dict):
            raise WorkerStartupUnavailable("spawned receipt is malformed")
        receipts.append(payload)
    if not receipts:
        return "pending"
    verified = False
    for payload in receipts:
        pid = payload.get("pid")
        if isinstance(pid, bool) or not isinstance(pid, int) or pid != grant.runtime_identity.pid:
            raise WorkerStartupUnavailable("spawned receipt names another process")
        if "runtime_identity" not in payload:
            continue  # legacy PID-only receipt: matches, but proves nothing further
        try:
            recorded = RuntimeIdentity.from_value(payload["runtime_identity"])
        except (RuntimeIdentityError, TypeError, ValueError) as exc:
            raise WorkerStartupUnavailable(f"spawned receipt identity is malformed: {exc}")
        if not same_runtime_identity(recorded, grant.runtime_identity):
            raise WorkerStartupUnavailable("spawned receipt identity conflicts with the grant")
        if str(payload.get("preparation_id") or "") != grant.preparation_id:
            raise WorkerStartupUnavailable("spawned receipt preparation conflicts with the grant")
        board = payload.get("board")
        if board is not None and str(board) != grant.board:
            raise WorkerStartupUnavailable("spawned receipt board conflicts with the grant")
        verified = True
    return "verified" if verified else "pending"


def _execution_summary(grant: WorkerGrantContext) -> dict[str, Any]:
    """Bounded capability roster from retained authority only.

    ``granted`` means authority was retained at startup — not permission to skip
    the per-call checks the executor still applies. Recipe ids only: argv, images,
    targets and every other configured detail stay out of a worker-visible payload.
    """
    authority = grant.execution
    if authority is None:
        return {
            "granted": False,
            "inspect": False,
            "recipes": [],
            "refusal": grant.execution_refusal or "execution_unavailable",
        }
    ids = sorted(
        {str(recipe["id"]) for recipe in authority.recipes if recipe.get("id")}
    )
    return {
        "granted": True,
        "inspect": bool(authority.inspect),
        "recipes": ids,
        "refusal": None,
    }


def _dispatch_receipt(connection, grant, task, run, metadata):
    """The native spawn receipt names the submitter here. Only the reserved child may use the grant."""
    import time
    reserved_json, digest = grant.dispatch
    reserved = json.loads(reserved_json)
    identity = grant.runtime_identity
    witness = metadata.get("dispatch_executor")
    assignment = {k: reserved[k] for k in ("execution_id", "epoch", "generation", "session_id", "profile_id")}
    try:
        info = Path(grant.db_path).stat()
        submitter, fingerprint = reserved["submitter"]
        proc = Path(f"/proc/{submitter}/stat").read_bytes().rsplit(b")", 1)[1].split()
        live = (proc[0] not in (b"Z", b"X") and fingerprint.rsplit("|", 1)[-1] == proc[19].decode())
    except (OSError, ValueError, AttributeError, IndexError) as exc:
        raise WorkerStartupUnavailable("dispatch submitter or board unavailable") from exc
    if (not live or reserved["board_file"] != [info.st_dev, info.st_ino]
            or any([row["worker_pid"], row["worker_started_at"]] != reserved["submitter"]
                   or type(row["claim_expires"]) is not int or row["claim_expires"] <= time.time() for row in (task, run))
            or not isinstance(witness, dict) or witness | assignment != reserved
            or submitter == identity.pid or reserved["pid"] != identity.pid
            or reserved["birth"] != identity.start_time / os.sysconf("SC_CLK_TCK")
            or reserved["runtime_identity"] != identity.as_dict() or reserved["claim_lock"] != grant.claim_lock
            or reserved["attempt_id"] != grant.preparation_id or metadata.get("dispatch_attempt") != grant.preparation_id
            or metadata.get("dispatch_activation") != digest or metadata.get("reserved_execution") != assignment["execution_id"]
            or grant.execution is None or reserved.get("execution_digest") != grant.execution.bound_digest
            or "execution_refusal" in reserved):
        raise WorkerStartupUnavailable("dispatch executor witness no longer matches the grant")
    for kind, expected in (("executor_prepared", witness), ("executor_reserved", reserved)):
        rows = connection.execute(
            "SELECT payload FROM task_events WHERE task_id=? AND run_id=? AND kind=? LIMIT 2",
            (grant.task_id, grant.run_id, kind)).fetchall()
        if len(rows) != 1 or json.loads(rows[0][0]) != expected:
            raise WorkerStartupUnavailable("dispatch executor receipt does not match the grant")
    return "verified"


def _native_receipt(connection, grant, task, metadata):
    from hermes_cli import kanban_db
    from hermes_cli.kanban_runtime import same_runtime_identity
    identity = grant.runtime_identity
    if not same_runtime_identity(identity, metadata.get("runtime_identity") or {}):
        raise WorkerStartupUnavailable("claim-time runtime identity does not match the grant")
    if (
        metadata.get("worker_pid") != identity.pid
        or metadata.get("worker_start_time") != identity.start_time
        or str(metadata.get("preparation_id") or "") != grant.preparation_id
    ):
        raise WorkerStartupUnavailable("claim-time worker provenance does not match the grant")
    # Native liveness semantics in addition to (never instead of) the exact
    # fingerprint above: an expired-but-live native claim stays valid, and a
    # recycled PID refuses instead of being repaired here.
    try:
        live = bool(kanban_db._claim_is_live(task))
    except Exception as exc:  # health: allow BLE001 -- unknown liveness must deny startup
        raise WorkerStartupUnavailable(f"worker liveness is unavailable: {exc}")
    if not live:
        raise WorkerStartupUnavailable("worker claim is not live")
    return _spawn_receipt(connection, grant)


def _read_startup(connection: sqlite3.Connection, grant: WorkerGrantContext) -> dict:
    identity = grant.runtime_identity
    task = connection.execute(_TASK_SQL, (grant.task_id,)).fetchone()
    if task is None:
        raise WorkerStartupUnavailable("worker task is not on the retained board")
    run = connection.execute(_RUN_SQL, (grant.run_id, grant.task_id)).fetchone()
    if run is None:
        raise WorkerStartupUnavailable("worker run is not on the retained board")

    if task["status"] != "running" or run["status"] != "running" or run["ended_at"] is not None:
        raise WorkerStartupUnavailable("worker run is no longer running")
    for row, label in ((task, "task"), (run, "run")):
        if not row["claim_lock"] or str(row["claim_lock"]) != grant.claim_lock:
            raise WorkerStartupUnavailable(f"{label} claim is no longer owned by this grant")
        if grant.dispatch is None and row["worker_pid"] != identity.pid:
            raise WorkerStartupUnavailable(f"{label} pid no longer matches the grant")
    if task["current_run_id"] != grant.run_id or run["id"] != grant.run_id:
        raise WorkerStartupUnavailable("worker run is no longer the claimed run")
    if str(task["assignee"] or "") != grant.profile or str(run["profile"] or "") != grant.profile:
        raise WorkerStartupUnavailable("worker profile no longer matches the grant")
    if not _same_existing_path(task["workspace_path"], grant.workspace):
        raise WorkerStartupUnavailable("worker workspace no longer matches the grant")
    metadata = _run_metadata(run)

    snapshot = {
        "task_id": grant.task_id,
        "run_id": grant.run_id,
        "profile": grant.profile,
        "board": grant.board,
        "workspace_path": os.path.abspath(grant.workspace),
        "workspace_kind": str(task["workspace_kind"] or ""),
        "branch_name": str(task["branch_name"] or ""),
        "preparation_id": grant.preparation_id,
        "runtime_identity": identity.as_dict(),
        "spawn_receipt": (_native_receipt(connection, grant, task, metadata) if grant.dispatch is None
                          else _dispatch_receipt(connection, grant, task, run, metadata)),
        # Why this worker can or cannot execute: the only finite diagnostic route a
        # withdrawn capability has. Descriptive; never a grant.
        "execution": _execution_summary(grant),
    }
    encoded = json.dumps(snapshot, sort_keys=True)
    if len(encoded.encode("utf-8")) > _MAX_SNAPSHOT_BYTES:
        raise WorkerStartupUnavailable("startup metadata exceeds the reporting bound")
    return snapshot


def worker_startup_snapshot() -> dict:
    """Return this worker's authenticated startup metadata as a fresh dictionary."""
    grant = _authorize()
    connection = _open_board(grant.db_path)
    try:
        return _read_startup(connection, grant)
    except sqlite3.Error as exc:
        raise WorkerStartupUnavailable(f"board is unavailable: {exc}")
    finally:
        with contextlib.suppress(sqlite3.Error):
            connection.execute("ROLLBACK")
        connection.close()
