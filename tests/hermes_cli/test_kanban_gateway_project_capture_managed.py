"""Worker project-plugin capture against managed dotenv encodings."""

import pytest

from tests.hermes_cli.test_kanban_gateway_restart_handoff import (
    _PROJECT_PLUGIN_CAPTURE_CASES,
    _assert_worker_project_plugin_capture_matches_profile_dotenv,
    worker_setup,
)


@pytest.mark.parametrize(
    ("dispatcher_gate", "scope", "encoding", "profile_env", "enabled"),
    _PROJECT_PLUGIN_CAPTURE_CASES[8:],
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
