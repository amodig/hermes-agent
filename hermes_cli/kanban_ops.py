"""Dispatcher and maintenance verbs for ``hermes kanban``: ``dispatch``,
``daemon`` (deprecated maintenance loop), ``tail``/``watch`` event streaming,
``gc`` and ``repair``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_dispatch as kbd
from hermes_cli import kanban_db_workspace as kbw
from hermes_cli.kanban_output import _err, _fmt_ts, _json_out, _print_json


def _kanban_config() -> dict:
    """``config.yaml`` ``kanban:`` section, or ``{}`` when config can't be loaded."""
    try:
        from hermes_cli.config import load_config
        cfg = load_config()
        return (cfg.get("kanban", {}) if isinstance(cfg, dict) else {}) or {}
    except Exception:
        return {}


def _poll_loop(interval: float, tick) -> int:
    """Run ``tick()`` every ``interval`` seconds (floor 0.1) until Ctrl-C."""
    try:
        while True:
            tick()
            time.sleep(max(0.1, interval))
    except KeyboardInterrupt:
        print("\n(stopped)")
        return 0


def _cmd_tail(args: argparse.Namespace) -> int:
    last_id = 0
    print(f"Tailing events for {args.task_id}. Ctrl-C to stop.")

    def tick():
        nonlocal last_id
        with kbc.connect_closing() as conn:
            events = kb.list_events(conn, args.task_id)
        for e in events:
            if e.id > last_id:
                pl = f" {e.payload}" if e.payload else ""
                print(f"[{_fmt_ts(e.created_at)}] {e.kind}{pl}", flush=True)
                last_id = e.id

    return _poll_loop(args.interval, tick)


def _cmd_dispatch(args: argparse.Namespace) -> int:
    # Same kanban.* caps as the gateway ticker; CLI --max beats kanban.max_spawn.
    caps = kbd.resolve_dispatch_caps(getattr(args, "max", None))
    board = kb._normalize_board_slug(getattr(args, "board", None))
    if board is None and not os.environ.get("HERMES_KANBAN_DB"):
        # Pin emitted recovery commands (handoff_refused[].command) to the
        # board connect() will actually open, so a copied command still
        # targets the right board after the operator switches boards. An
        # explicit HERMES_KANBAN_DB path may not map to any board slug, so
        # leave the command board-less in that case.
        board = kb.get_current_board()
    with kbc.connect_closing(board=board) as conn:
        res = kbd.dispatch_once(
            conn,
            dry_run=args.dry_run,
            board=board,
            failure_limit=getattr(args, "failure_limit", kbd.DEFAULT_FAILURE_LIMIT),
            **caps,
        )
    if getattr(args, "json", False):
        _print_json({
            **{k: getattr(res, k)
               for k in ("reclaimed", "crashed", "timed_out", "stale", "auto_blocked",
                         "interrupted", "cancelled", "promoted", "reaped_terminal_workers")},
            "spawned": [
                {"task_id": tid, "assignee": who, "workspace": ws} for (tid, who, ws) in res.spawned
            ],
            "skipped_unassigned": res.skipped_unassigned,
            "skipped_nonspawnable": res.skipped_nonspawnable,
            "skipped_per_profile_capped": [
                {"task_id": tid, "assignee": who, "current": current}
                for (tid, who, current) in res.skipped_per_profile_capped
            ],
            "auto_assigned_default": res.auto_assigned_default,
            "respawn_guarded": [
                {"task_id": tid, "reason": reason}
                for (tid, reason) in res.respawn_guarded
            ],
            "handoff_refused": res.handoff_refused,
            "rate_limited": res.rate_limited,
            "skipped_locked": res.skipped_locked,
            "memory_pressure": res.memory_pressure,
            "reconciled_worker_scopes": res.reconciled_worker_scopes,
        }, ascii=True)
        return 0
    print(f"Reclaimed:    {res.reclaimed}")
    if res.reaped_terminal_workers:
        print(f"Reaped workers of finished tasks: {', '.join(res.reaped_terminal_workers)}")
    if res.reconciled_worker_scopes:
        # Operator-facing: an unreaped scope is what holds the single worker slot.
        scopes = ", ".join(
            f"{event['unit']} ({event['reason']}/{event['outcome']})"
            for event in res.reconciled_worker_scopes
        )
        print(f"Worker scopes: {scopes}")
    for label, items in (
        ("Crashed:     ", res.crashed),
        ("Interrupted: ", res.interrupted),
        ("Cancelled:   ", res.cancelled),
        ("Timed out:   ", res.timed_out),
        ("Stale:       ", res.stale),
        ("Auto-blocked:", res.auto_blocked),
    ):
        print(f"{label} {len(items)}")
        if items:
            print(f"  {', '.join(items)}")
    print(f"Promoted:     {res.promoted}")
    print(f"Spawned:      {len(res.spawned)}")
    tag = " (dry)" if args.dry_run else ""
    for tid, who, ws in res.spawned:
        print(f"  - {tid}  ->  {who}  @ {ws or '-'}{tag}")
    if res.auto_assigned_default:
        print(
            f"Auto-assigned to kanban.default_assignee={caps['default_assignee']!r}: "
            f"{', '.join(res.auto_assigned_default)}"
        )
    if res.skipped_unassigned:
        print(f"Skipped (unassigned): {', '.join(res.skipped_unassigned)}")
    for tid, who, current in res.skipped_per_profile_capped:
        print(f"Deferred ({who} at per-profile cap, {current} running): {tid}")
    if res.skipped_nonspawnable:
        print(
            f"Skipped (non-spawnable assignee — terminal lane, OK): "
            f"{', '.join(res.skipped_nonspawnable)}"
        )
    for tid, reason in res.respawn_guarded:
        print(f"Guarded ({reason}): {tid}")
    for refusal in res.handoff_refused:
        print(f"Handoff refused ({refusal['kind']}): {refusal['task_id']}")
        print(f"  {refusal['reason']}")
        for key in ("expected_head_sha", "actual_head_sha"):
            if key in refusal:
                print(f"  {key}: {refusal[key]}")
        print(f"  Recovery: {refusal['recovery']}")
        if refusal["command"]:
            print(f"  {refusal['command']}")
    if res.rate_limited:
        print(f"Rate-limited (released to ready, no failure counted): {', '.join(res.rate_limited)}")
    if res.skipped_locked:
        print("Skipped: another dispatcher holds this board's lock (no writes this tick)")
    if res.memory_pressure:
        print(f"Memory pressure {res.memory_pressure}: new workers restricted this tick")
    return 0


_DAEMON_DEPRECATED = (
    "hermes kanban daemon: DEPRECATED — the dispatcher now runs\ninside the gateway. To use "
    "kanban:\n\n    hermes gateway start       # starts the gateway + embedded dispatcher\n\nReady "
    "tasks will be picked up on the next dispatcher tick\n(default: every 60 seconds). Configure "
    "via config.yaml:\n\n    kanban:\n      dispatch_in_gateway: true      # default\n      "
    "dispatch_interval_seconds: 60\n      failure_limit: 2              # consecutive non-success "
    "attempts before auto-block\n\nOnly the guarded gateway can launch workers."
)


def _cmd_daemon(args: argparse.Namespace) -> int:
    """Keep the legacy --force maintenance and alert loop, without executor authority."""
    if not getattr(args, "force", False):
        return _err(_DAEMON_DEPRECATED, 2)

    # Init before printing "started" so the DB path is right and init errors
    # surface immediately.
    kb.init_db()

    pidfile = getattr(args, "pidfile", None)
    if pidfile:
        try:
            Path(pidfile).parent.mkdir(parents=True, exist_ok=True)
            Path(pidfile).write_text(str(os.getpid()), encoding="utf-8")
        except OSError as exc:
            print(f"warning: could not write pidfile {pidfile}: {exc}", file=sys.stderr)

    verbose = bool(getattr(args, "verbose", False))
    print(
        f"Kanban maintenance loop (interval={args.interval}s, pid={os.getpid()}). "
        "Ctrl-C to stop. Only the guarded gateway can launch workers.",
        file=sys.stderr,
    )

    # Health telemetry: warn when every tick finds ready work but spawns
    # nothing (broken profile, PATH drift, missing venv, credential loss) —
    # the per-task breaker auto-blocks quietly, so the operator needs a signal.
    # Guard-held ready work is tracked separately: it names a specific card and
    # its recovery even while the rest of the queue still spawns.
    HEALTH_WINDOW = 6  # ticks (default 30s at interval=5)
    # One limiter per alert class: a persistent guard hold must not consume the
    # slot that reports a profile/PATH failure, and vice versa.
    health_state: dict[str, Any] = {
        "bad_ticks": 0, "guarded_ticks": 0, "guard_holds": [],
        "last_guard_warn_at": 0, "last_stuck_warn_at": 0,
    }

    def _spawnable_ids() -> list[str]:
        """Ids of ready/review tasks the dispatcher would spawn for.
        Control-plane lanes pulled via ``claim_task`` are correctly idle, not stuck."""
        try:
            with kbc.connect_closing() as conn:
                return kbd.spawnable_lane_ids(conn)
        except Exception:  # health: allow BLE001 -- telemetry must fail open: any probe error reads as no pending work rather than killing the dispatch tick
            return []

    def _on_tick(res):
        pending = _spawnable_ids()
        holds = list(getattr(res, "respawn_guarded", None) or [])
        # Count only pending work the guard does not already explain, so a guard
        # hold cannot masquerade as a profile/PATH failure.
        held_ids = {task_id for task_id, _reason in holds}
        unexplained = [task_id for task_id in pending if task_id not in held_ids]
        if (bool(res.skipped_unassigned) or unexplained) and not res.spawned:
            health_state["bad_ticks"] += 1
        else:
            health_state["bad_ticks"] = 0
        if holds:
            health_state["guarded_ticks"] += 1
            health_state["guard_holds"] = holds
        else:
            health_state["guarded_ticks"] = 0
        # Warn once per HEALTH_WINDOW bad ticks in each class, at most every 5
        # minutes per class.
        now = int(time.time())
        if health_state["guarded_ticks"] >= HEALTH_WINDOW and now - health_state["last_guard_warn_at"] >= 300:
            print(
                f"[{_fmt_ts(now)}] WARN dispatcher: "
                f"{kbd.respawn_guard_alert(health_state['guard_holds'], health_state['guarded_ticks'])}",
                file=sys.stderr, flush=True,
            )
            health_state["last_guard_warn_at"] = now
        if health_state["bad_ticks"] >= HEALTH_WINDOW and now - health_state["last_stuck_warn_at"] >= 300:
            held = kbd.describe_suppression([res])
            held = f" Last tick held back: {held}." if held else ""
            print(
                f"[{_fmt_ts(now)}] WARN dispatcher stuck: ready queue non-empty for "
                f"{health_state['bad_ticks']} consecutive ticks but 0 workers spawned "
                f"successfully.{held} Check profile health (venv, PATH, credentials) and `hermes "
                f"kanban list --status ready` / `hermes kanban list --status blocked` for "
                f"recent spawn_failed tasks.",
                file=sys.stderr, flush=True,
            )
            health_state["last_stuck_warn_at"] = now
        if not verbose:
            return
        did_work = (
            res.reclaimed or res.crashed or res.timed_out or res.promoted
            or res.spawned or res.auto_blocked or res.stale
            or res.interrupted or res.cancelled or res.reaped_terminal_workers
            or res.reconciled_worker_scopes
        )
        if did_work:
            print(
                f"[{_fmt_ts(int(time.time()))}] reclaimed={res.reclaimed} "
                f"crashed={len(res.crashed)} timed_out={len(res.timed_out)} stale={len(res.stale)} "
                f"interrupted={len(res.interrupted)} cancelled={len(res.cancelled)} "
                f"reaped_terminal_workers={len(res.reaped_terminal_workers)} "
                f"reconciled_worker_scopes={len(res.reconciled_worker_scopes)} "
                f"promoted={res.promoted} spawned={len(res.spawned)} "
                f"auto_blocked={len(res.auto_blocked)}",
                flush=True,
            )

    try:
        kbd.run_daemon(
            interval=args.interval,
            max_spawn=args.max,
            failure_limit=getattr(args, "failure_limit", kbd.DEFAULT_FAILURE_LIMIT),
            on_tick=_on_tick,
        )
    finally:
        if pidfile:
            try:
                Path(pidfile).unlink()
            except OSError:
                pass
    print("(dispatcher stopped)")
    return 0


def _cmd_watch(args: argparse.Namespace) -> int:
    """Live-stream task_events to the terminal."""
    kinds = {k.strip() for k in args.kinds.split(",") if k.strip()} if args.kinds else None
    print(f"Watching kanban events (initial board '{kb.get_current_board()}'). Ctrl-C to stop.", flush=True)
    # Seed cursor at the latest id so we don't replay history.
    with kbc.connect_closing() as conn:
        cursor = int(conn.execute("SELECT COALESCE(MAX(id), 0) AS m FROM task_events").fetchone()["m"])

    def tick():
        nonlocal cursor
        with kbc.connect_closing() as conn:
            rows = conn.execute(
                "SELECT e.id, e.task_id, e.kind, e.payload, e.created_at,        t.assignee, "
                "t.tenant FROM task_events e LEFT JOIN tasks t ON t.id = e.task_id WHERE e.id > ? "
                "ORDER BY e.id ASC LIMIT 200",
                (cursor,),
            ).fetchall()
        for r in rows:
            cursor = max(cursor, int(r["id"]))
            if (kinds and r["kind"] not in kinds) or (args.assignee and r["assignee"] != args.assignee) \
                    or (args.tenant and r["tenant"] != args.tenant):
                continue
            try:
                payload = json.loads(r["payload"]) if r["payload"] else None
            except Exception:
                payload = None
            pl = f" {payload}" if payload else ""
            print(
                f"[{_fmt_ts(kb._to_epoch(r['created_at']))}] {r['task_id']:10s} "
                f"{r['kind']:18s} (@{r['assignee'] or '-'}){pl}",
                flush=True,
            )

    return _poll_loop(args.interval, tick)


def _cmd_gc(args: argparse.Namespace) -> int:
    """Remove archived tasks' scratch workspaces, old events, and old worker logs."""
    import shutil
    event_days = getattr(args, "event_retention_days", 30)
    log_days = getattr(args, "log_retention_days", 30)
    if event_days < 0 or log_days < 0:
        return _err("kanban gc: retention days must be >= 0 (0 disables that sweep)", 2)
    scratch_root = kb.workspaces_root()
    removed_ws = 0
    with kbc.connect_closing() as conn:
        rows = conn.execute(
            "SELECT id, workspace_kind, workspace_path, branch_name FROM tasks "
            "WHERE status = 'archived'"
        ).fetchall()
        for row in rows:
            if row["workspace_kind"] == "worktree":
                # Backstop for worktrees that escaped the completion/archive hook.
                # Same safety predicate: only clean, fully-pushed worktrees go.
                wt_path = row["workspace_path"]
                if wt_path and Path(wt_path).is_dir():
                    if kbw._defer_shared_worktree_cleanup(conn, row["id"], wt_path):
                        continue
                    kbw._cleanup_worktree_workspace(row["id"], wt_path, row["branch_name"])
                    if not Path(wt_path).is_dir():
                        removed_ws += 1
                continue
            if row["workspace_kind"] != "scratch":
                continue
            path = Path(row["workspace_path"] or (scratch_root / row["id"]))
            # Same containment predicate as completion cleanup (#28818): strictly below a
            # managed root, never the root itself (which holds every task's scratch dir).
            # Cheap existence/symlink check first: most rows were already cleaned at
            # completion, and rmtree refuses a symlink (so it must not be counted).
            if not path.is_dir() or path.is_symlink() or not kbw._is_managed_scratch_path(path):
                continue
            if kbw._defer_shared_workspace_cleanup(conn, row["id"], path):
                continue
            shutil.rmtree(path, ignore_errors=True)
            if not path.exists():
                removed_ws += 1

    removed_events = 0
    if event_days:
        with kbc.connect_closing() as conn:
            removed_events = kb.gc_events(conn, older_than_seconds=event_days * 24 * 3600)
    removed_logs = kb.gc_worker_logs(older_than_seconds=log_days * 24 * 3600) if log_days else 0
    print(f"GC complete: {removed_ws} workspace(s), "
          f"{removed_events} event row(s), {removed_logs} log file(s) removed")
    return 0


def _cmd_repair(args: argparse.Namespace) -> int:
    """Integrity check + narrow index-REINDEX auto-repair. Dispatched BEFORE
    the auto ``kb.init_db()`` (init refuses corrupt DBs). Exit 0 = healthy /
    repaired / no DB file, 1 = still corrupt."""
    try:
        report = kbc.repair_db()
    except Exception as exc:  # locked/busy probe, unexpected I/O
        return _err(f"kanban repair: {exc}")

    if getattr(args, "json", False):
        _print_json({
            "status": report.status,
            "db_path": str(report.db_path),
            "messages": report.messages,
            "post_repair_messages": report.post_repair_messages,
            "backup_path": str(report.backup_path) if report.backup_path else None,
            "reindexed": report.reindexed,
        }, ascii=True)
        return 0 if report.status in {"ok", "repaired", "missing"} else 1

    if report.status == "missing":
        print(f"No kanban DB at {report.db_path} — nothing to repair.")
        return 0
    if report.status == "ok":
        print(f"{report.db_path}: integrity_check ok — no repair needed.")
        return 0
    if report.status == "repaired":
        print(f"{report.db_path}: repaired.")
        print(f"  reindexed: {', '.join(report.reindexed)}")
        if report.backup_path:
            print(f"  pre-repair backup: {report.backup_path}")
        print("  integrity_check now ok.")
        return 0
    # still corrupt
    def err(line: str) -> None:
        print(line, file=sys.stderr)

    err(f"{report.db_path}: CORRUPT.")
    for line in (report.messages or [])[:10]:
        err(f"  {line}")
    if report.reindexed:
        err(f"  REINDEX ({', '.join(report.reindexed)}) attempted but integrity_check is still failing:")
        for line in (report.post_repair_messages or [])[:10]:
            err(f"    {line}")
    else:
        err("  Not an index-only failure — automatic REINDEX repair does not apply (fail-closed).")
    if report.backup_path:
        err(f"  corrupt copy quarantined at: {report.backup_path}")
    err(
        "  Recover manually (copy kanban.db aside FIRST, then run "
        "`sqlite3 <copy> \".recover\"` into a fresh file — never against "
        "the live path, a WAL-reset-vulnerable sqlite3 CLI can corrupt it "
        "further) or move the file aside to start a new board."
    )
    return 1


def _profile_author() -> str:
    """Best-effort author name for an interactive CLI call."""
    from hermes_cli.profiles import current_profile_name
    return current_profile_name("user") or "user"


def _cmd_rework_review(args: argparse.Namespace) -> int:
    board = str(getattr(args, "board", "") or "").strip()
    if not board:
        return _err("kanban rework-review requires an explicit --board <slug>", 2)
    reason = " ".join(getattr(args, "reason", ()) or ())
    reason = str(kb.redact_review_value(reason)).strip()
    if not reason:
        return _err("kanban rework-review requires a non-empty --reason", 2)
    with kbc.connect_closing() as conn:
        try:
            outcome = kb.rework_review_graph(
                conn,
                args.implementation_id,
                getattr(args, "reviewer_id", None),
                getattr(args, "tester_id", None),
                expected_implementation_version=args.expected_implementation_version,
                expected_reviewer_version=getattr(args, "expected_reviewer_version", None),
                expected_tester_version=getattr(args, "expected_tester_version", None),
                reason=reason,
                author=_profile_author(),
            )
        except (ValueError, kb.LifecycleEvidenceError) as exc:
            return _err(f"kanban: rework-review: {exc}")
    if _json_out(args, outcome):
        return 0
    print(
        f"Reworked {args.implementation_id} -> {outcome['status']} "
        f"(invalidated {len(outcome['invalidated'])} dependent card(s))"
    )
    return 0
