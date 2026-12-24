"""Plugin RPC methods and session events work the same under ``plugins.isolation: host`` as in-process,
on a gateway serving two profiles: the plugin belongs to the secondary one."""

import os
import sys

import hermes_yaml as yaml
import pytest

from hermes_cli import plugins as plugins_mod
from hermes_cli.plugins import PluginManager
from tests.gateway.test_session_plugin_rpc import two_profile_runner

PLUGIN = '''
import os, threading
from hermes_cli.plugin_events import emit_plugin_session_event

CTX = []

def _state(params, *, session_id, **kw):
    ctx = CTX[0]
    return {"n": params.get("n"), "session_id": session_id, "pid": os.getpid(),
            "ctx": ctx.emit_to_session(session_id, "pane.changed", {"via": "ctx"}),
            "module": emit_plugin_session_event(ctx.plugin_id, session_id, "pane.changed", {"via": "module"})}

async def _async(params, *, session_id, **kw):
    return {"async": True, "session_id": session_id, "pid": os.getpid()}

def _from_thread(params, *, session_id, **kw):
    out = []
    worker = threading.Thread(target=lambda: out.append(CTX[0].emit_to_session(session_id, "pane.thread", {})))
    worker.start()
    worker.join(10)
    return out

def _not_json(params, *, session_id, **kw):
    try:
        emit_plugin_session_event(CTX[0].plugin_id, session_id, "pane.changed", {"x": float("nan")})
    except ValueError:
        return "ValueError"
    return "sent"

def register(ctx):
    CTX.append(ctx)
    ctx.register_rpc("pane.state", _state)
    ctx.register_rpc("pane.async", _async)
    ctx.register_rpc("pane.thread", _from_thread)
    ctx.register_rpc("pane.nan", _not_json)
'''


@pytest.mark.platforms("any")  # the host is a child process: its env/home resolution is per-OS
@pytest.mark.parametrize("isolation", ["host", "in_process"])
def test_plugin_rpc_and_session_events_in_either_isolation_mode(tmp_path, monkeypatch, isolation):
    from gateway import run_api
    from hermes_cli.plugins_dispatch import resolve_plugin_command_result
    from hermes_constants import reset_hermes_home_override, set_hermes_home_override

    launch, secondary = tmp_path / "launch", tmp_path / "secondary"
    plugin_dir = secondary / "plugins" / "hostrpc"
    plugin_dir.mkdir(parents=True)
    launch.mkdir()
    (plugin_dir / "plugin.yaml").write_text(yaml.safe_dump({"name": "hostrpc", "version": "1.0"}), encoding="utf-8")
    (plugin_dir / "__init__.py").write_text(PLUGIN, encoding="utf-8")
    (secondary / "config.yaml").write_text(yaml.safe_dump(
        {"plugins": {"enabled": ["hostrpc"], "isolation": isolation}}), encoding="utf-8")
    empty_bundled = tmp_path / "bundled"
    empty_bundled.mkdir()
    monkeypatch.setenv("HOME", str(tmp_path / "os-home"))
    monkeypatch.setenv("HERMES_HOME", str(launch))
    monkeypatch.setattr(plugins_mod, "get_bundled_plugins_dir", lambda: empty_bundled)
    runner, frames = two_profile_runner(launch, secondary)
    monkeypatch.setattr(run_api, "_ACTIVE_RUNNER", runner)

    manager = PluginManager(str(secondary))
    manager.discover_and_load()

    def call(name, **params):
        # As the gateway calls it: in the owning profile's scope (``async_owner_scope``).
        token = set_hermes_home_override(secondary)
        try:
            handler = manager._plugin_rpc_methods[f"plugin.hostrpc.{name}"]
            return resolve_plugin_command_result(handler(params, session_id="in-secondary"))
        finally:
            reset_hermes_home_override(token)

    try:
        assert manager._plugins["hostrpc"].error is None
        state = call("pane.state", n=3)
        assert (state["pid"] != os.getpid()) is (isolation == "host")
        assert (state["n"], state["session_id"], state["ctx"], state["module"]) == (3, "in-secondary", True, True)
        assert [f["params"]["payload"]["via"] for f in frames[secondary]] == ["ctx", "module"]
        assert call("pane.async") == {"async": True, "session_id": "in-secondary", "pid": state["pid"]}
        assert call("pane.thread") == [True]
        assert frames[secondary][-1]["params"]["type"] == "plugin.hostrpc.pane.thread"
        assert call("pane.nan") == "ValueError"
        assert frames[launch] == [] and len(frames[secondary]) == 3
        manager.unload("hostrpc")
        assert manager._plugin_rpc_methods == {}
    finally:
        manager.unload()
        host = getattr(manager, "_plugin_host_instance", None)
        if host is not None:
            host.shutdown()
        for name in [m for m in sys.modules if m.endswith("hostrpc")]:
            sys.modules.pop(name, None)


SENDER = '''
import asyncio
from pathlib import Path
from hermes_cli.plugin_events import emit_plugin_session_event

CTX, PENDING = [], set()

def _own(params, *, session_id, **kw):
    return emit_plugin_session_event(CTX[0].plugin_id, session_id, "pane.own", {})

async def _own_async(params, *, session_id, **kw):
    return emit_plugin_session_event(CTX[0].plugin_id, session_id, "pane.own_async", {})

def _foreign(params, *, session_id, **kw):
    return emit_plugin_session_event("not-loaded", session_id, "pane.changed", {})

async def _later(params, *, session_id, **kw):
    ctx, gate = CTX[0], Path(params["gate"])
    async def emit_when_open():
        while not gate.is_file():
            await asyncio.sleep(0.01)
        result = emit_plugin_session_event(ctx.plugin_id, session_id, "pane.late", {})
        gate.write_text(str(result), encoding="ascii")

    # ctx.spawn_task is cancelled on unload; this task deliberately outlives its load.
    task = asyncio.create_task(emit_when_open())
    PENDING.add(task)
    task.add_done_callback(PENDING.discard)
    return True

def register(ctx):
    CTX.append(ctx)
    for name, fn in (("own", _own), ("own_async", _own_async), ("foreign", _foreign), ("later", _later)):
        ctx.register_rpc(f"pane.{name}", fn)
'''


@pytest.mark.platforms("any")  # the host is a child process: its env/home resolution is per-OS
@pytest.mark.parametrize("profiles", ["single", "two"])
def test_hosted_session_event_is_sent_only_as_the_live_plugin_running_it(tmp_path, monkeypatch, caplog, profiles):
    """A hosted plugin's module-level emit goes out under its own id only from its current load: a
    foreign ``plugin_id``, and a task left running from a load since unloaded (a forced reload into the
    same host too), get False and publish nothing."""
    from types import SimpleNamespace

    from gateway import run_api
    from gateway.config import Platform
    from gateway.session_authorities import SessionAuthorities
    from hermes_cli.plugins_dispatch import resolve_plugin_command_result
    from hermes_constants import reset_hermes_home_override, set_hermes_home_override
    from tests.gateway.test_session_plugin_rpc import _live
    from tests.waiting import wait_until

    launch = tmp_path / "launch"
    home = launch if profiles == "single" else tmp_path / "secondary"
    plugin_dir = home / "plugins" / "hostrpc"
    plugin_dir.mkdir(parents=True)
    launch.mkdir(exist_ok=True)
    (plugin_dir / "plugin.yaml").write_text(yaml.safe_dump({"name": "hostrpc", "version": "1.0"}), encoding="utf-8")
    (plugin_dir / "__init__.py").write_text(SENDER, encoding="utf-8")
    (home / "config.yaml").write_text(yaml.safe_dump(
        {"plugins": {"enabled": ["hostrpc"], "isolation": "host"}}), encoding="utf-8")
    empty_bundled = tmp_path / "bundled"
    empty_bundled.mkdir()
    monkeypatch.setenv("HOME", str(tmp_path / "os-home"))
    monkeypatch.setenv("HERMES_HOME", str(launch))
    monkeypatch.setattr(plugins_mod, "get_bundled_plugins_dir", lambda: empty_bundled)
    registry, frames = SessionAuthorities(launch), {}
    for profile in dict.fromkeys((launch, home)):
        live = _live(Platform.TELEGRAM, "sess")
        frames[profile] = []
        live.event_stream.observers.add(frames[profile].append)
        registry.add(profile, SimpleNamespace(profile_id=str(profile), sessions={"sess": live}, agent=lambda ref: None))
    monkeypatch.setattr(run_api, "_ACTIVE_RUNNER", SimpleNamespace(session_authorities=registry))

    manager = PluginManager(str(home))
    manager.discover_and_load()

    def call(name, params=None):
        token = set_hermes_home_override(home)
        try:
            handler = manager._plugin_rpc_methods[f"plugin.hostrpc.{name}"]
            return resolve_plugin_command_result(handler(params or {}, session_id="sess"))
        finally:
            reset_hermes_home_override(token)

    def sent():
        return [f["params"]["type"] for f in frames[home]]

    def refused():
        return [r.getMessage() for r in caplog.records if "refused" in r.getMessage()]

    def assert_refused(gate):
        gate.touch()
        assert wait_until(lambda: gate.read_text(encoding="ascii"),
                          what=f"the {gate.name} task's emit result") == "False"

    reload_gate, unload_gate = tmp_path / "reload", tmp_path / "unload"
    try:
        assert manager._plugins["hostrpc"].error is None
        assert (call("pane.own"), call("pane.own_async")) == (True, True)
        assert sent() == ["plugin.hostrpc.pane.own", "plugin.hostrpc.pane.own_async"]
        caplog.set_level("WARNING", logger="hermes_cli.plugins")
        assert call("pane.foreign") is False
        assert call("pane.later", {"gate": str(reload_gate)}) is True
        pid = manager._plugin_host_instance.pid
        manager.discover_and_load(force=True)  # reload-plugins: the same host loads the plugin again
        assert manager._plugin_host_instance.pid == pid and manager._plugins["hostrpc"].error is None
        assert call("pane.own") is True  # the new load sends
        assert_refused(reload_gate)
        assert call("pane.later", {"gate": str(unload_gate)}) is True
        assert manager.unload("hostrpc")
        assert_refused(unload_gate)
        assert len(refused()) == 3 and "'not-loaded'" in refused()[0]
        assert all("sender 'hostrpc' (load " in message for message in refused())
        assert sent() == ["plugin.hostrpc.pane.own", "plugin.hostrpc.pane.own_async", "plugin.hostrpc.pane.own"]
        assert all(frames[p] == [] for p in frames if p != home)
    finally:
        manager.unload()
        host = getattr(manager, "_plugin_host_instance", None)
        if host is not None:
            host.shutdown()
        for name in [m for m in sys.modules if m.endswith("hostrpc")]:
            sys.modules.pop(name, None)
