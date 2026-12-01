"""A restarted standalone dispatcher cannot take an unowned card."""
import os
from pathlib import Path
import subprocess
import sys

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_db_connect import connect_closing


def test_two_standalone_processes_never_open_a_run(tmp_path, monkeypatch):
    home = tmp_path / "state"
    (home / "profiles" / "coder").mkdir(parents=True)
    (home / "profiles/coder/config.yaml").write_text("{}\n")
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home))
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    with connect_closing() as board:
        tid = kb.create_task(board, title="held across dispatcher restart", assignee="coder")
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "TZ", "LANG") if k in os.environ}
    env.update(HOME=str(tmp_path), USERPROFILE=str(tmp_path), HERMES_HOME=str(home), HERMES_KANBAN_HOME=str(home),
               XDG_RUNTIME_DIR=str(tmp_path), DBUS_SESSION_BUS_ADDRESS=f"unix:path={tmp_path}/bus",
               DBUS_SYSTEM_BUS_ADDRESS=f"unix:path={tmp_path}/system-bus")
    probe = """from hermes_cli import kanban_db_dispatch as d
from hermes_cli.kanban_db_connect import connect_closing
from tools import process_registry as pr
import sys
pr.autonomous_boundary_inventory = lambda: {'worker_scopes': []}
with connect_closing() as conn:
    result = d.dispatch_once(conn, max_spawn=1, reconcile_orphans=False)
    assert not result.spawned and result.respawn_guarded == [(sys.argv[1], 'kanban_executor_grant_unavailable')]
"""
    for _ in range(2):
        subprocess.run([sys.executable, "-c", probe, tid], env=env, cwd=Path(__file__).resolve().parents[2],
                       check=True, timeout=60)
    with connect_closing() as board:
        assert kb.get_task(board, tid).status == "ready" and not kb.list_runs(board, tid)
    assert not (kb.worker_logs_dir() / f"{tid}.log").exists()
