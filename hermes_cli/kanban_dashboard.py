"""Task projections and effort estimates for the Kanban dashboard."""

from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import asdict
from typing import Any, Optional

from hermes_cli import kanban_db, kanban_diagnostics as kd
from hermes_cli.config import load_config


_CARD_SUMMARY_PREVIEW_CHARS = 200
_ACTIVE_LIFECYCLE_PHASE_UNSET = object()


def _task_dict(
    task: kanban_db.Task,
    *,
    latest_summary: Optional[str] = None,
    conn: Optional[sqlite3.Connection] = None,
    lifecycle_state: Optional[dict[str, Any]] = None,
    dependency_state: Optional[dict[str, Any]] = None,
    active_lifecycle_phase: Any = _ACTIVE_LIFECYCLE_PHASE_UNSET,
    current_run_started_at: Optional[int] = None,
) -> dict[str, Any]:
    d = asdict(task)
    try:
        d["age"] = kanban_db.task_age(task)
    except Exception:  # health: allow BLE001 -- age is optional; a broken timestamp must not hide the card
        d["age"] = {
            "created_age_seconds": None,
            "started_age_seconds": None,
            "time_to_complete_seconds": None,
        }
    d["latest_summary"] = latest_summary
    if conn is not None:
        d["lifecycle"] = (
            lifecycle_state
            if lifecycle_state is not None
            else kanban_db.get_lifecycle_state(conn, task.id)
        )
        d["dependencies"] = (
            dependency_state
            if dependency_state is not None
            else kanban_db.evaluate_dependencies(conn, task.id)
        )
        if active_lifecycle_phase is _ACTIVE_LIFECYCLE_PHASE_UNSET:
            if task.status == "running" and task.current_run_id:
                active_lifecycle_phase = kanban_db._retry_status_for_run(
                    conn, task.id, task.current_run_id,
                )
            elif task.status == "blocked":
                active_lifecycle_phase = kanban_db._resume_status_from_events(conn, task.id)
    if (
        active_lifecycle_phase is not _ACTIVE_LIFECYCLE_PHASE_UNSET
        and active_lifecycle_phase is not None
    ):
        d["active_lifecycle_phase"] = active_lifecycle_phase
    # Start of the current task_runs row (``tasks.started_at`` is the FIRST-EVER
    # start; after a retry the run clock must tick from the fresh run).
    d["current_run_started_at"] = current_run_started_at
    return d


def _active_lifecycle_phases(
    conn: sqlite3.Connection, tasks: list[kanban_db.Task],
) -> dict[str, str]:
    current = {
        task.id: int(task.current_run_id)
        for task in tasks
        if task.status == "running" and task.current_run_id
    }
    phases: dict[str, str] = {
        task.id: "review"
        for task in tasks
        if (
            task.status == "blocked"
            and kanban_db._resume_status_from_events(conn, task.id) == "review"
        )
    }
    if not current:
        return phases
    ids = list(current)
    run_ids = list(current.values())
    rows = conn.execute(
        "SELECT task_id, run_id, payload FROM task_events "
        f"WHERE task_id IN ({_placeholders(ids)}) "
        f"AND run_id IN ({_placeholders(run_ids)}) "
        "AND kind != 'heartbeat' AND kind = 'claimed' ORDER BY task_id DESC, id DESC",
        (*ids, *run_ids),
    ).fetchall()
    for row in rows:
        task_id = row["task_id"]
        if task_id in phases or int(row["run_id"] or 0) != current.get(task_id):
            continue
        if kanban_db._json_dict(row["payload"]).get("source_status") == "review":
            phases[task_id] = "review"
    return phases


def _attachment_dict(a: kanban_db.Attachment) -> dict[str, Any]:
    """``stored_path`` is the absolute on-disk path workers read; UI downloads by ``id``."""
    return {
        "id": a.id, "task_id": a.task_id, "filename": a.filename, "content_type": a.content_type,
        "size": a.size, "uploaded_by": a.uploaded_by, "stored_path": a.stored_path, "created_at": a.created_at}


def _placeholders(ids: list) -> str:
    return ",".join(["?"] * len(ids))


def _compute_task_diagnostics(
    conn: sqlite3.Connection, task_ids: Optional[list[str]] = None,
    *, board: Optional[str] = None,
) -> dict[str, list[dict]]:
    """``{task_id: [diagnostic_dict, ...]}`` (tasks with none omitted) via three aggregate
    queries (tasks, events, runs) — slurps the board; paginate if profiling shows a hotspot."""
    if task_ids is not None and not task_ids:
        return {}
    diag_config = kd.config_from_runtime_config(load_config())
    if task_ids is not None:
        rows = conn.execute(f"SELECT * FROM tasks WHERE id IN ({_placeholders(task_ids)})", tuple(task_ids)).fetchall()
    else:
        rows = conn.execute("SELECT * FROM tasks WHERE status != 'archived'").fetchall()
    if not rows:
        return {}
    row_ids = [r["id"] for r in rows]

    task_filter = f"task_id IN ({_placeholders(row_ids)})"

    def _rows_by_task(query: str) -> dict[str, list]:
        by_task: dict[str, list] = {tid: [] for tid in row_ids}
        for row in conn.execute(query, row_ids):
            by_task[row["task_id"]].append(row)
        return by_task

    # Liveness rules use tasks.last_heartbeat_at. The partial index skips the
    # heartbeat log while preserving arrival order within each card's history.
    events_by_task = _rows_by_task(
        f"SELECT * FROM task_events WHERE {task_filter} AND kind != 'heartbeat' ORDER BY task_id, id")
    runs_by_task = _rows_by_task(f"SELECT * FROM task_runs WHERE {task_filter} ORDER BY id")
    graph_by_task = kanban_db.task_graph_contexts(conn, row_ids)
    # One batched projection for the whole board: a per-task call would add a
    # query set per card to every /board and /diagnostics request.
    guards_by_task = kanban_db.get_dispatch_guards(conn, row_ids, board=board)
    out: dict[str, list[dict]] = {}
    for r in rows:
        tid = r["id"]
        diags = kd.compute_task_diagnostics(
            r, events_by_task[tid], runs_by_task[tid], config=diag_config, graph=graph_by_task.get(tid),
            dispatch_guard=guards_by_task.get(tid))
        if diags:
            out[tid] = [d.to_dict() for d in diags]
    return out


def _warnings_summary_from_diagnostics(diagnostics: list[dict]) -> Optional[dict]:
    """Compact card badge summary ``{count, kinds, latest_at, highest_severity}``; None when empty."""
    if not diagnostics:
        return None
    kinds: dict[str, int] = {}
    count = latest = 0
    highest_idx, highest_sev = -1, None
    for d in diagnostics:
        n = d.get("count", 1)
        kinds[d["kind"]] = kinds.get(d["kind"], 0) + n
        count += n
        latest = max(latest, d.get("last_seen_at") or 0)
        sev = d.get("severity")
        if sev in kd.SEVERITY_ORDER and kd.SEVERITY_ORDER.index(sev) > highest_idx:
            highest_idx, highest_sev = kd.SEVERITY_ORDER.index(sev), sev
    return {"count": count, "kinds": kinds, "latest_at": latest, "highest_severity": highest_sev}


def _attach_diagnostics(task_d: dict, diags: Optional[list[dict]]) -> None:
    """Full list in the payload (drawer renders without a second round-trip); card badge gets the summary."""
    if diags:
        task_d["diagnostics"] = diags
        task_d["warnings"] = _warnings_summary_from_diagnostics(diags)


def _links_for(conn: sqlite3.Connection, task_id: str) -> dict[str, Any]:
    """Return ids plus typed requirement metadata for a task's graph edges."""
    edges = [
        {
            "parent_id": row["parent_id"],
            "child_id": row["child_id"],
            "requirement": row["requirement"],
        }
        for row in conn.execute(
            "SELECT parent_id, child_id, requirement FROM task_links "
            "WHERE parent_id = ? OR child_id = ? ORDER BY parent_id, child_id",
            (task_id, task_id),
        )
    ]
    return {
        "parents": [edge["parent_id"] for edge in edges if edge["child_id"] == task_id],
        "children": [edge["child_id"] for edge in edges if edge["parent_id"] == task_id],
        "edges": edges,
    }


def _link_tasks(conn: sqlite3.Connection, links: dict[str, list[str]]) -> list[dict]:
    """One {id, title, status} row per linked task, so UIs can render titles
    instead of raw ids. Dropped/foreign rows are simply absent — callers fall
    back to the id."""
    rows = []
    for task_id in dict.fromkeys([*links["parents"], *links["children"]]):
        task = kanban_db.get_task(conn, task_id)
        if task:
            rows.append({"id": task.id, "title": task.title, "status": task.status})
    return rows


# Estimate: rough token/complexity read via the auxiliary model. NOT a dollar cost.
_ESTIMATE_SYSTEM_PROMPT = (
    "You estimate how much work an autonomous coding agent will spend on a "
    "kanban task. Given the task title and description, respond with STRICT "
    "JSON only (no prose, no code fence):\n"
    '{"est_tokens": <integer total tokens across the whole run>, '
    '"complexity": "S"|"M"|"L", '
    '"rationale": "<one short sentence>"}\n'
    "Base the token figure on a realistic multi-turn agent run (reading files, "
    "tool calls, edits, retries) — not a single reply. S≈small/localized, "
    "M≈multi-file, L≈broad or ambiguous. Be honest that this is a rough guess.")


def _cap(s: Optional[str], n: int) -> str:
    s = (s or "").strip()
    return s if len(s) <= n else s[:n] + "…"


def _run_estimate(title: str, body: Optional[str], *, task_id: Optional[str]) -> dict:
    """Never raises — config/parse/API errors become ``{"ok": False, "reason"}`` so the UI renders them inline."""
    if not (title or "").strip():
        return {"ok": False, "reason": "a title is required to estimate"}
    try:
        from agent.auxiliary_client import call_llm  # health: allow PLC0415 -- model dependencies are optional outside estimation
    except Exception:  # health: allow BLE001 -- optional client initialization failures are inline errors
        return {"ok": False, "reason": "auxiliary client unavailable"}
    user_msg = f"Title: {_cap(title, 400)}\n\nDescription:\n{_cap(body, 4000) or '(none)'}"
    # Headless like specify/decompose's _call_aux: without a bound affinity scope the relay-affinity
    # headers are omitted and the OpenCode Go relay answers 400 MissingSessionID (#112043). The
    # create dialog has no task yet, so it shares one stable key.
    from agent.portal_tags import get_affinity_scope, reset_affinity_scope, set_affinity_scope  # health: allow PLC0415 -- load with optional model client
    affinity_token = None if get_affinity_scope() else set_affinity_scope(f"kanban:{task_id or 'estimate'}")
    try:
        resp = call_llm(
            task="kanban_estimator",
            messages=[{"role": "system", "content": _ESTIMATE_SYSTEM_PROMPT}, {"role": "user", "content": user_msg}],
            temperature=0.0, max_tokens=300, timeout=60)
    except Exception as exc:  # health: allow BLE001 -- report provider failure without leaking its payload
        return {"ok": False, "reason": f"LLM error: {type(exc).__name__}"}
    finally:
        if affinity_token is not None:
            reset_affinity_scope(affinity_token)
    try:
        raw = (resp.choices[0].message.content or "").strip()
        model = getattr(resp, "model", None)
    except (AttributeError, IndexError, TypeError):
        raw, model = "", None

    # Same tolerant JSON-blob extraction the specifier uses.
    try:
        m = None if raw.lstrip().startswith("{") else re.search(r"\{.*\}", raw, re.DOTALL)
        obj = json.loads(m.group(0) if m else raw)
        parsed = obj if isinstance(obj, dict) else None
    except (TypeError, ValueError):
        parsed = None
    if not parsed:
        return {"ok": False, "reason": "could not parse an estimate from the model"}
    try:
        est_tokens = int(parsed.get("est_tokens") or 0)
    except (TypeError, ValueError):
        est_tokens = 0
    complexity = str(parsed.get("complexity") or "").strip().upper()
    return {
        "ok": True, "est_tokens": est_tokens, "complexity": complexity if complexity in {"S", "M", "L"} else None,
        "rationale": str(parsed.get("rationale") or "").strip() or None, "model": model}
