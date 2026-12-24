"""Relative tool paths and context files must use the card workspace (#34619, #41312)."""
import json

from hermes_cli import kanban_db as kb, kanban_db_connect as kbc
from tests.hermes_cli.test_kanban_worker_spawn_toolsets import claimed_policy


def test_terminal_cwd_pinned_to_workspace(monkeypatch, tmp_path):
    home, workspace = tmp_path / "home", tmp_path / "workspace"
    home.mkdir()
    workspace.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("TERMINAL_CWD", str(home))
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="cwd pin", assignee="default", workspace_kind="dir",
                             workspace_path=str(workspace))
        policy = claimed_policy(conn, kb.claim_task(conn, tid), home)
    assert policy.cwd == json.loads(policy.terminal_json)["TERMINAL_CWD"] == str(workspace)
    assert json.loads(policy.kanban_json)["workspace"] == str(workspace)
