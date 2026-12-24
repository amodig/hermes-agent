from __future__ import annotations

from pathlib import Path

import pytest


def _make_task(kb, *, assignee: str):
    return kb.Task(
        id="t_spawn_tools",
        title="spawn tools",
        body=None,
        assignee=assignee,
        status="running",
        priority=0,
        created_by="test",
        created_at=1,
        started_at=None,
        completed_at=None,
        workspace_kind="dir",
        workspace_path=None,
        claim_lock="lock",
        claim_expires=None,
        tenant=None,
        current_run_id=7,
    )


def test_worker_profile_toolsets_survive_real_cli_parse(monkeypatch, tmp_path):
    """Manual profile assignment should keep that profile's CLI tools.

    Regression guard for dispatcher-spawned workers that boot with
    HERMES_KANBAN_TASK: the worker must not collapse to only kanban lifecycle
    tools when the assigned profile's top-level ``toolsets`` is the default
    composite. The spawned CLI gets an explicit --toolsets pin resolved from
    platform_toolsets.cli; model_tools appends task-scoped kanban tools later.
    """
    root = tmp_path / ".hermes"
    profile = root / "profiles" / "elias"
    profile.mkdir(parents=True)
    profile.joinpath("config.yaml").write_text(
        """
platform_toolsets:
  cli:
    - clarify
    - code_execution
    - delegation
    - file
    - memory
    - session_search
    - skills
    - terminal
    - web
toolsets:
  - hermes-cli
agent:
  disabled_toolsets: []
""".lstrip(),
        encoding="utf-8",
    )
    root.joinpath("config.yaml").write_text("toolsets:\n  - kanban\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(root))

    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_dispatch as kbd

    from hermes_cli._parser import build_top_level_parser

    argv = kbd._worker_argv(_make_task(kb, assignee="elias"), "elias", profile)
    parser, _subparsers, _chat_parser = build_top_level_parser()
    assert argv[:2] == ["-p", "elias"]
    args = parser.parse_args(argv[2:])
    pinned = args.toolsets.split(",")
    for required in ("terminal", "web", "file", "skills", "code_execution", "delegation"):
        assert required in pinned


def test_worker_model_override_survives_real_cli_parse(monkeypatch, tmp_path):
    """The dispatcher's pre-``chat`` model flag must reach ``args.model``.

    This is an integration contract between Kanban's worker argv builder and
    the real CLI parser. A parser default once erased the explicit override,
    silently sending the worker to its profile default or fallback instead.
    """
    root = tmp_path / ".hermes"
    (root / "profiles" / "elias").mkdir(parents=True)
    root.joinpath("config.yaml").write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(root))

    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_dispatch as kbd
    from hermes_cli._parser import build_top_level_parser

    task = _make_task(kb, assignee="elias")
    task.model_override = "gpt-5.6-sol"
    task.provider_override = "openrouter"
    task.reasoning_effort = "high"
    argv = kbd._worker_argv(task, "elias", root / "profiles" / "elias")

    parser, _subparsers, _chat_parser = build_top_level_parser()
    # Profile selection is attached by the outer CLI bootstrap rather than
    # build_top_level_parser(); remove that already-validated prefix and parse
    # the worker flags/subcommand through the real shared parser.
    assert argv[:2] == ["-p", "elias"]
    args = parser.parse_args(argv[2:])

    assert args.model == "gpt-5.6-sol"
    assert args.provider == "openrouter"
    assert args.reasoning == "high"
    assert args.query == "work kanban task t_spawn_tools"


@pytest.mark.parametrize("multiplex", [False, True])
def test_routed_worker_receives_only_assignee_values(monkeypatch, tmp_path, multiplex):
    """A routed worker on either host mode must not receive ambient dispatcher settings."""
    root = tmp_path / ".hermes"
    profile = root / "profiles" / "elias"
    profile.mkdir(parents=True)
    profile.joinpath("config.yaml").write_text("{}\n", encoding="utf-8")
    profile.joinpath(".env").write_text("MY_PASSTHROUGH_VAR=elias-value\n", encoding="utf-8")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(root))
    monkeypatch.setenv("MY_PASSTHROUGH_VAR", "dispatcher-value")
    # Injected into the dispatcher only (systemd, op run): one on its passthrough list, one not.
    root.joinpath("config.yaml").write_text(
        "terminal:\n  env_passthrough:\n    - MY_PASSTHROUGH_VAR\n    - DISPATCHER_ONLY_TOKEN\n", encoding="utf-8")
    monkeypatch.setenv("DISPATCHER_ONLY_TOKEN", "dispatcher-secret")
    monkeypatch.setenv("SERVICE_INJECTED_SETTING", "dispatcher-setting")
    monkeypatch.setenv("XDG_SERVICE_TOKEN", "dispatcher-xdg-secret")  # XDG_ is not a safe namespace
    # An allowlisted name the dispatcher's own .env defines is that profile's, not the host's.
    root.joinpath(".env").write_text("HTTPS_PROXY=http://user:pw@dispatcher-proxy:3128\n", encoding="utf-8")
    monkeypatch.setenv("HTTPS_PROXY", "http://user:pw@dispatcher-proxy:3128")
    # Host policy the cold-started gateway must share with the rest of the host.
    host = {"HERMES_GATEWAY_LOCK_DIR": str(tmp_path / "locks"), "XDG_STATE_HOME": str(tmp_path / "state"),
            "HERMES_DISABLE_LAZY_INSTALLS": "1", "HTTP_PROXY": "http://host-proxy:3128",
            "SSH_AUTH_SOCK": str(tmp_path / "ssh-agent.sock")}
    for name, value in host.items():
        monkeypatch.setenv(name, value)

    from agent.secret_scope import set_multiplex_active
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_worker_runtime import _worker_launch_env

    set_multiplex_active(multiplex)
    try:
        captured = _worker_launch_env(_make_task(kb, assignee="elias"), str(tmp_path))
    finally:
        set_multiplex_active(False)

    assert captured["HERMES_HOME"] == str(profile)
    assert captured["HERMES_KANBAN_RUN_ID"] == "7"
    assert captured["HERMES_KANBAN_CLAIM_LOCK"] == "lock"
    assert captured["MY_PASSTHROUGH_VAR"] == "elias-value"
    for name in ("DISPATCHER_ONLY_TOKEN", "SERVICE_INJECTED_SETTING", "XDG_SERVICE_TOKEN", "HTTPS_PROXY"):
        assert name not in captured, name
    for name, value in host.items():
        assert captured.get(name) == value, name


def test_resolve_worker_cli_toolsets_uses_profile_home_not_parent_config(monkeypatch, tmp_path):
    root = tmp_path / ".hermes"
    profile = root / "profiles" / "elias"
    profile.mkdir(parents=True)
    root.joinpath("config.yaml").write_text("platform_toolsets:\n  cli:\n    - kanban\n", encoding="utf-8")
    profile.joinpath("config.yaml").write_text(
        """
platform_toolsets:
  cli:
    - terminal
    - web
toolsets:
  - hermes-cli
""".lstrip(),
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(root))

    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_dispatch as kbd

    resolved = kbd._resolve_worker_cli_toolsets(str(profile))

    assert resolved is not None
    assert "terminal" in resolved
    assert "web" in resolved
    # Opt-in is no longer inferred for ordinary chats. The dispatcher-owned
    # worker gets lifecycle tools at schema assembly, independently of the
    # assignee's saved chat selection.
    monkeypatch.setenv("HERMES_KANBAN_TASK", "t_spawn_tools")
    from model_tools import get_tool_definitions
    names = {t["function"]["name"] for t in get_tool_definitions(resolved, quiet_mode=True, skip_tool_search_assembly=True)}
    assert "kanban_complete" in names
    assert "kanban_list" not in names
    assert resolved != ["kanban"]


from tests._fixtures.autonomous_boundary import stub_scope_capability


@pytest.fixture(autouse=True)
# health: allow F811 -- pytest injects stub_scope_capability by imported fixture name
def _scope_capability_for_argv_assertions(stub_scope_capability):
    """These tests assert the argv/env a gateway worker launch would use, never a
    real scope: a runner with no user bus cannot create one, and the runtime now
    refuses an autonomous child it cannot place."""
    return stub_scope_capability


def test_worker_effort_pin_reaches_the_real_cli_parser(monkeypatch, tmp_path):
    """#58: a card's pinned effort must survive profile-wide and per-model settings.

    The reported route (``openai-codex/gpt-6-astra/xhigh``) inherited ``high`` because the
    spawn argv omitted ``--reasoning``; the profile carries ``high`` both globally and for
    that model, so only the card's own pin can produce ``xhigh``.
    """
    root = tmp_path / ".hermes"
    profile = root / "profiles" / "elias"
    profile.mkdir(parents=True)
    root.joinpath("config.yaml").write_text("{}\n", encoding="utf-8")
    profile.joinpath("config.yaml").write_text(
        "agent:\n"
        "  reasoning_effort: high\n"
        "  reasoning_overrides:\n"
        "    gpt-6-astra: high\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(root))

    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_dispatch as kbd
    from hermes_cli._parser import build_top_level_parser

    task = _make_task(kb, assignee="elias")
    task.model_override = "gpt-6-astra"
    task.provider_override = "openai-codex"
    task.reasoning_effort = "xhigh"
    argv = kbd._worker_argv(task, "elias", profile)

    assert argv[argv.index("--reasoning") + 1] == "xhigh"
    parser, _subparsers, _chat_parser = build_top_level_parser()
    args = parser.parse_args(argv[2:])
    assert (args.model, args.provider, args.reasoning) == ("gpt-6-astra", "openai-codex", "xhigh")


def claimed_policy(conn, task, profile_home, *, board="default", config=None):
    from gateway.session_kanban import build_kanban_policy

    params = dict(board=board, task_id=task.id, run_id=task.current_run_id, claim_lock=task.claim_lock)
    return build_kanban_policy(conn, params, config or {"model": "fixture"}, profile_home=profile_home)[0]


def test_worker_toolsets_come_from_the_assignee_profile_not_the_parent_config(tmp_path, monkeypatch):
    """The worker's toolsets are frozen by the assignee profile's own gateway (its config), never
    by the dispatcher's root/active profile: a root config that only lists ``kanban`` must not
    reach a worker whose profile grants ``terminal`` and ``web``."""
    import json
    from contextlib import closing

    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect
    from persistence.core.errors import AuthorityRefusal
    from gateway.session_kanban import build_kanban_policy

    profile = tmp_path / "profiles" / "elias"
    profile.mkdir(parents=True)
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_HOME", str(profile))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    monkeypatch.setattr("hermes_cli.profiles.resolve_profile_env", lambda name: str(profile))
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    kb.create_board("owned")  # explicit creation; connect() never creates a board (#43243)
    with closing(connect(board="owned")) as conn:
        task_id = kb.create_task(conn, title="t", body="b", assignee="elias",
                                 workspace_kind="dir", workspace_path=str(workspace))
        kb.recompute_ready(conn)
        task = kb.claim_task(conn, task_id)
        params = dict(board="owned", task_id=task.id, run_id=task.current_run_id, claim_lock=task.claim_lock)
        assignee_config = {"model": {"default": "m", "provider": "custom"},
                           "platform_toolsets": {"cli": ["terminal", "web"]}, "toolsets": ["hermes-cli"]}
        policy, _ = build_kanban_policy(conn, params, assignee_config, profile_home=profile)
        assert {"terminal", "web", "kanban"} <= set(policy.toolsets)
        with pytest.raises(AuthorityRefusal, match="profile_mismatch"):
            build_kanban_policy(conn, params, assignee_config, profile_home=tmp_path)
    assert json.loads(policy.kanban_json)["profile"] == "elias"
