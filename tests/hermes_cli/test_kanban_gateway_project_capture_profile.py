"""Worker project-plugin capture against profile-local dotenv encodings."""

import pytest

from hermes_cli.kanban_worker_runtime import _worker_project_plugins_enabled
from hermes_cli.profiles_run_elsewhere import mark_profile_run_elsewhere
from tests.hermes_cli.test_kanban_gateway_restart_handoff import (
    _PROJECT_PLUGIN_CAPTURE_CASES,
    _assert_worker_project_plugin_capture_matches_profile_dotenv,
    worker_setup,
)


@pytest.mark.parametrize(
    ("dispatcher_gate", "scope", "encoding", "profile_env", "enabled"),
    _PROJECT_PLUGIN_CAPTURE_CASES[:8],
)
def test_worker_project_plugin_capture_matches_profile_dotenv(
    # health: allow F811 -- pytest injects worker_setup by imported fixture name
    worker_setup, monkeypatch,
    dispatcher_gate, scope, encoding, profile_env, enabled,
):
    _assert_worker_project_plugin_capture_matches_profile_dotenv(
        worker_setup, monkeypatch,
        dispatcher_gate, scope, encoding, profile_env, enabled,
    )


@pytest.mark.parametrize("filename", [".env", ".op.env"])
def test_worker_gate_skips_foreign_profile_but_keeps_managed_policy(tmp_path, monkeypatch, filename):
    profile = tmp_path / "profiles" / "coder"
    profile.mkdir(parents=True)
    managed = tmp_path / "managed"
    managed.mkdir()
    monkeypatch.setenv("HERMES_MANAGED_DIR", str(managed))
    mark_profile_run_elsewhere("coder", "sandbox", root=tmp_path)
    gate = "HERMES_ENABLE_PROJECT_PLUGINS=1\n"
    (profile / filename).write_text(gate, encoding="utf-8")
    env = {"HERMES_HOME": str(profile)}
    assert not _worker_project_plugins_enabled(env)
    (managed / ".env").write_text(gate, encoding="utf-8")
    assert _worker_project_plugins_enabled(env)
