"""Workspace code must not run even before the managed executor asks for a grant."""
import json
import subprocess
import uuid

import pytest

from gateway.session_kanban_dispatch import _sealed_executor
from tests.hermes_cli.test_kanban_gateway_restart_handoff import _capture_component, worker_setup


@pytest.mark.platforms("linux")
@pytest.mark.parametrize("pythonpath", [None, ".", "./", "{extra}:", ":{extra}", "{workspace}"])
# health: allow F811 -- pytest injects worker_setup by imported fixture name
def test_managed_executor_ignores_workspace_imports(worker_setup, pythonpath):
    workspace, task = worker_setup
    generation, env = _capture_component(workspace, task)
    attempt = uuid.uuid4().hex
    _, argv = _sealed_executor(generation, attempt, "unused-pin")
    marker = workspace / "untrusted-import"
    for name in ("hermes_bootstrap.py", "inspect.py", "selectors.py", "hermes_cli/__init__.py", "json.py"):
        path = workspace / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(f"open({str(marker)!r}, 'w').close()\nraise SystemExit(42)\n", encoding="utf-8")
    env.pop("PYTHONSAFEPATH", None)
    env.pop("PYTHONPATH", None)
    if pythonpath is not None:
        env["PYTHONPATH"] = pythonpath.format(extra=workspace.parent / "extra", workspace=workspace)

    # Deliberately use the least trusted cwd. EOF must refuse activation after the sealed hello.
    result = subprocess.run(argv, cwd=workspace, env=env, stdin=subprocess.DEVNULL,
                            capture_output=True, text=True, timeout=60, check=False)
    assert not marker.exists()
    assert result.returncode != 0 and "kanban_executor_grant_unavailable" in result.stderr, result.stderr
    hello = json.loads(result.stdout)
    assert (hello["phase"], hello["preparation_id"]) == ("pre_import", attempt)
