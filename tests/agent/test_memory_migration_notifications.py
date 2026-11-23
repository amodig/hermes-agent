"""A configured memory provider that cannot be recovered at agent start is shown to the user,
never only logged (#119769): the CLI prints it; other drivers get a warn notice, which a
messaging-gateway agent (callbacks wired per turn) replays on its first turn."""
from types import SimpleNamespace

import pytest

from agent.agent_init import _init_memory
from agent.deadline import MAX_SAFE_TIMEOUT_S
from agent.status_output import StatusOutputMixin
from hermes_cli import memory_provider_migration as mig


class StartupAgent(StatusOutputMixin):
    enabled_toolsets = disabled_toolsets = tools = []
    valid_tool_names = set()
    log_prefix = ""
    quiet_mode = False
    status_callback = notice_callback = tool_progress_callback = None

    def __init__(self, platform):
        self.platform = platform
        self.printed = []

    def _vprint(self, message, **kwargs):
        self.printed.append(message)


def _start(tmp_path, monkeypatch, platform):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setattr(mig, "_attempted", set())
    monkeypatch.setattr("pm.install.lazy_installs_allowed", lambda: False)
    agent = StartupAgent(platform)
    monkeypatch.setattr(agent, "_warning_presentation_enabled", lambda: True)
    _init_memory(agent, {"memory": {"provider": "scout_missing_provider"}}, False, platform)
    assert agent._memory_manager is None and not (tmp_path / "plugins").exists()
    return agent


def test_cli_start_prints_the_refusal(tmp_path, monkeypatch):
    agent = _start(tmp_path, monkeypatch, "cli")
    assert any("hermes plugins install scout_missing_provider" in line for line in agent.printed)


def test_gateway_start_replays_the_refusal_once_on_first_turn(tmp_path, monkeypatch):
    agent = _start(tmp_path, monkeypatch, "telegram")
    notices = []
    agent.notice_callback = notices.append  # the gateway wires this per turn, after __init__
    agent._replay_startup_warnings()
    agent._replay_startup_warnings()
    assert len(notices) == 1 and notices[0].level == "warn"
    assert "hermes plugins install scout_missing_provider" in notices[0].text


@pytest.mark.parametrize("settings, expected", [
    ({}, 8.0),
    ({"external_prefetch_timeout": 25}, 25.0),
    *[({"external_prefetch_timeout": bad}, 8.0)
      for bad in (None, True, "25", -1, 0, float("nan"), float("inf"), MAX_SAFE_TIMEOUT_S + 1, 10**100)],
    ({"external_prefetch_timeout": MAX_SAFE_TIMEOUT_S}, MAX_SAFE_TIMEOUT_S),
])
def test_external_prefetch_timeout_from_active_config(tmp_path, monkeypatch, settings, expected):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    provider = SimpleNamespace(
        name="fixture", is_available=lambda: True, initialize=lambda **_: None,
        get_tool_schemas=list,
    )
    monkeypatch.setattr("plugins.memory.load_memory_provider", lambda _: provider)
    monkeypatch.setattr("agent.agent_init._memory_provider_init_kwargs",
                        lambda agent, platform: {"session_id": agent.session_id})
    agent = StartupAgent("cli")
    agent.session_id = "fixture"
    _init_memory(agent, {"memory": {
        "provider": "fixture", "memory_enabled": False, "user_profile_enabled": False, **settings,
    }}, False, "cli")
    assert agent._memory_manager.get_provider("fixture") is provider
    assert agent._memory_manager._external_prefetch_timeout == expected
