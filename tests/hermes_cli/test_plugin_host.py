"""plugins.isolation: host — third-party plugins run in a per-profile host process, reached only via ctx."""

import json
import os
import sys
import time

import hermes_yaml as yaml
import pytest

from hermes_cli import plugins as plugins_mod
from hermes_cli.plugins import PluginManager
from tests.hermes_cli.plugin_host_support import (
    PROBE_PLUGIN,
    _home_with_plugins,
)


PLATFORM_PLUGIN = '''
def register(ctx):
    ctx.register_platform("x", "X", adapter_factory=lambda cfg: None, check_fn=lambda: True)
'''


@pytest.mark.platforms("any")
@pytest.mark.parametrize("operation", ["spawn_task", "on_unload"])
def test_hosted_context_task_and_cleanup_contracts(tmp_path, monkeypatch, operation):
    bodies = {
        "spawn_task": '''
async def register(ctx):
    async def work():
        return 42
    task = ctx.spawn_task(work(), name="contract-task")
    assert await task == 42
    assert task.done() and task.get_name() == "contract-task"
''',
        "on_unload": '''
from pathlib import Path
import os
def register(ctx):
    marker = Path(os.environ["HERMES_HOME"]) / "cleanup"
    def cleanup():
        with marker.open("a") as handle:
            handle.write("once\\n")
    handle = ctx.on_unload(cleanup)
    assert handle.active
    handle.dispose()
    handle.dispose()
    assert not handle.active
    ctx.on_unload(cleanup)
''',
    }
    home = _home_with_plugins(tmp_path, monkeypatch, {"contract": bodies[operation]})
    manager = PluginManager()
    try:
        manager.discover_and_load()
        assert manager._plugins["contract"].error is None
        if operation == "on_unload":
            assert (home / "cleanup").read_text().splitlines() == ["once"]
        manager.unload()
        if operation == "on_unload":
            assert (home / "cleanup").read_text().splitlines() == ["once", "once"]
    finally:
        manager._plugin_host().shutdown()


@pytest.mark.platforms("posix")  # os._exit / SIGKILL process semantics
def test_plugin_runs_out_of_process_with_ctx_round_trips_and_survives_host_crash(tmp_path, monkeypatch):
    from agent import image_gen_registry
    from agent.image_gen_provider import ImageGenProvider
    from tools.registry import registry

    _home_with_plugins(tmp_path, monkeypatch, {"hostprobe": PROBE_PLUGIN, "platformprobe": PLATFORM_PLUGIN})
    manager = PluginManager()
    manager.discover_and_load()
    try:
        # The plugin's code never entered this interpreter, yet its registrations are ordinary.
        assert not any("hostprobe" in name for name in sys.modules)
        assert manager._plugins["hostprobe"].error is None
        first = json.loads(registry.dispatch("hostprobe_pid", {"x": 1}, scope=manager.scope_key))
        host_pid = first["pid"]
        assert host_pid != os.getpid()
        # A handler calling back into Hermes while Hermes waits on it (nested ctx.dispatch_tool).
        nested = json.loads(registry.dispatch("hostprobe_nested", {}, scope=manager.scope_key))
        assert nested["pid"] == host_pid and nested["x"] == "nested"
        # Hooks fire in the host; provider objects arrive as instances of the ABC Hermes checks.
        manager.invoke_hook("post_tool_call", tool_name="read_file", args={}, result="ok")
        assert "read_file" in json.loads(registry.dispatch("hostprobe_pid", {}, scope=manager.scope_key))["seen"]
        painter = image_gen_registry.get_provider("hostpainter")
        assert isinstance(painter, ImageGenProvider)
        assert painter.generate("cat") == {"success": True, "image": f"cat@{host_pid}"}
        # Live-object ctx surfaces fail the plugin with the boundary's reason, not a crash.
        assert "register_platform" in str(manager._plugins["platformprobe"].error)
        # ...and the error names the setting that loads it (gateway start logs it on every start).
        assert "plugins.isolation: in_process" in str(manager._plugins["platformprobe"].error)

        # A plugin killing its host costs one tool error; Hermes keeps running and the host restarts.
        crashed = registry.dispatch("hostprobe_crash", {}, scope=manager.scope_key)
        assert "plugin host" in crashed
        deadline, result = time.monotonic() + 15, ""
        while time.monotonic() < deadline:
            result = registry.dispatch("hostprobe_pid", {}, scope=manager.scope_key)
            if '"pid"' in result:
                break
            time.sleep(0.2)
        assert json.loads(result)["pid"] not in {host_pid, os.getpid()}
    finally:
        manager.unload()
        manager._plugin_host().shutdown()


@pytest.mark.platforms("any")
def test_failed_registration_cancels_background_work_and_runs_cleanup(tmp_path, monkeypatch):
    home = _home_with_plugins(tmp_path, monkeypatch, {"failedprobe": '''
import asyncio, os
from pathlib import Path

async def register(ctx):
    home = Path(os.environ["HERMES_HOME"])
    async def background():
        while not (home / "release").exists():
            await asyncio.sleep(0.01)
        (home / "unexpected-side-effect").touch()
    ctx.spawn_task(background())
    ctx.on_unload(lambda: (home / "cleaned").touch())
    await asyncio.sleep(0.05)
    raise ValueError("registration failed")
'''})
    manager = PluginManager()
    try:
        manager.discover_and_load()
        assert "registration failed" in str(manager._plugins["failedprobe"].error)
        assert (home / "cleaned").exists()
        (home / "release").touch()
        time.sleep(0.1)  # health: allow HX013 -- observe several poll intervals for forbidden work after release
        assert not (home / "unexpected-side-effect").exists()
        assert manager._plugin_host().alive
    finally:
        manager.unload()
        manager._plugin_host().shutdown()


@pytest.mark.platforms("any")
@pytest.mark.parametrize("stall", ["register", "async_register", "import"])
def test_load_deadline_retires_child_work_without_stopping_siblings(tmp_path, monkeypatch, stall):
    import threading

    from hermes_cli import plugins_loader
    from tools.registry import registry

    home = _home_with_plugins(tmp_path, monkeypatch, {"deadlineobserver": '''
import asyncio, json, os, sys

def register(ctx):
    async def inspect(args, **kw):
        await asyncio.sleep(0)  # let any wrongly accepted late task reach its side effect
        runtime = ctx._runtime
        key = "deadlineprobe"
        with runtime._lock:
            retained = [name for name in (
                "contexts", "loading", "modules", "plugin_paths", "background_tasks", "unload_callbacks"
            ) if key in getattr(runtime, name)]
            if key in runtime.owners.values():
                retained.append("refs")
        return json.dumps({"pid": os.getpid(), "retained": retained,
            "imported": any(name == args["module"] or name.startswith(args["module"] + ".")
                            for name in sys.modules.copy())})
    ctx.register_tool(name="deadline_inspect", toolset="deadlineobserver",
        schema={"name": "deadline_inspect", "description": "Inspect the child",
                "parameters": {"type": "object", "properties": {}}},
        handler=inspect, is_async=True)
'''})
    manager = plugins_mod.get_plugin_manager()
    host = manager._plugin_host()
    plugin_dir = home / "plugins" / "deadlineprobe"
    plugin_dir.mkdir()
    (plugin_dir / "__init__.py").write_text(f"STALL = {stall!r}\n" + '''
import asyncio, os, time
from pathlib import Path

home = Path(os.environ["HERMES_HOME"])
if STALL == "import":
    (home / "stall-started").touch()
    while not (home / "finish-register").exists():
        time.sleep(0.01)

async def background():
    (home / "background-started").touch()
    try:
        while not (home / "release-background").exists():
            await asyncio.sleep(0.01)
        (home / "unexpected-background").touch()
    finally:
        (home / "background-stopped").touch()

async def late_background():
    (home / "unexpected-late-task").touch()

def late(ctx):
    for call in (
        lambda: ctx.spawn_task(late_background()),
        lambda: ctx.on_unload(lambda: (home / "unexpected-late-cleanup").touch()),
        lambda: ctx.register_tool(name="deadline_late", toolset="deadlineprobe",
            schema={"name": "deadline_late", "description": "Late registration",
                    "parameters": {"type": "object", "properties": {}}},
            handler=lambda args, **kw: "late"),
    ):
        try:
            call()
        except RuntimeError:
            pass
    (home / "late-attempted").touch()

async def async_register(ctx):
    try:
        while not (home / "finish-register").exists():
            await asyncio.sleep(0.01)
    finally:
        late(ctx)  # also exercise code running as cancellation unwinds an async register()

def register(ctx):
    if STALL == "import":
        (home / "unexpected-register").touch()
        return
    ctx.on_unload(lambda: ctx.dispatch_tool("deadline_cleanup", {}))
    ctx.spawn_task(background())
    (home / "stall-started").touch()
    if STALL == "async_register":
        return async_register(ctx)
    while not (home / "finish-register").exists():
        time.sleep(0.01)
    late(ctx)
''', encoding="utf-8")
    manifest = plugins_mod.PluginManifest(name="deadlineprobe", source="user", path=str(plugin_dir))
    cleaned = []
    registry.register(
        name="deadline_cleanup", toolset="deadlineobserver",
        schema={"name": "deadline_cleanup", "description": "Cleanup",
                "parameters": {"type": "object", "properties": {}}},
        scope=manager.scope_key, handler=lambda args, **kw: cleaned.append(True) or "cleaned")
    load_done = threading.Event()

    def load():
        try:
            manager._load_plugin(manifest)
        finally:
            load_done.set()

    loader = threading.Thread(target=load, daemon=True)

    def await_marker(name):
        deadline = time.monotonic() + 15
        while not (home / name).exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert (home / name).exists(), name

    try:
        # Warm canonical discovery so later callbacks cannot load a second observer host.
        manager.discover_and_load()
        assert manager._plugins["deadlineobserver"].error is None
        pid = host.info["pid"]
        (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {
            "enabled": ["deadlineobserver", "deadlineprobe"], "isolation": "host",
            "load_timeout_seconds": 5,
        }}), encoding="utf-8")
        loader.start()
        await_marker("stall-started")
        assert load_done.wait(15), "deadline cleanup waited on stalled import/register()"
        assert "timed out" in str(manager._plugins["deadlineprobe"].error)
        assert not manager._plugins["deadlineprobe"].enabled
        if stall != "import":
            assert cleaned == [True]  # cleanup could still call back through the parent context
            await_marker("background-stopped")
        if stall != "async_register":
            manager._load_plugin(manifest)
            assert "previous load" in str(manager._plugins["deadlineprobe"].error)
        assert host.alive and host.info["pid"] == pid
        module_name = manager._policy_module_name(manifest)
        assert json.loads(registry.dispatch(
            "deadline_inspect", {"module": module_name}, scope=manager.scope_key))["pid"] == pid
        (home / "finish-register").touch()
        (home / "release-background").touch()
        for worker in plugins_loader._ABANDONED_LOADERS:
            if worker.name == "plugin-load:deadlineprobe":
                worker.join(5)
                assert not worker.is_alive()
        if stall != "import":
            await_marker("late-attempted")
        state = json.loads(registry.dispatch(
            "deadline_inspect", {"module": module_name}, scope=manager.scope_key))
        assert state == {"pid": pid, "retained": [], "imported": False}
        assert "deadlineprobe" not in host._contexts
        assert not any(handle.plugin_key == "deadlineprobe" for handle in host._handles.values())
        assert "deadlineprobe" not in manager._ownership_ledger
        assert "deadline_late" not in manager._plugin_tool_names
        assert not list(home.glob("unexpected-*"))
        # Once the retired worker is gone, a fresh attempt at that same key is usable.
        (plugin_dir / "__init__.py").write_text('''
def register(ctx):
    ctx.register_tool(name="deadline_late", toolset="deadlineprobe",
        schema={"name": "deadline_late", "description": "Fresh registration",
                "parameters": {"type": "object", "properties": {}}},
        handler=lambda args, **kw: "reloaded")
''', encoding="utf-8")
        manager._load_plugin(manifest)
        assert manager._plugins["deadlineprobe"].error is None
        assert registry.dispatch("deadline_late", {}, scope=manager.scope_key) == "reloaded"
        assert host.alive and host.info["pid"] == pid
    finally:
        (home / "finish-register").touch()
        (home / "release-background").touch()
        if loader.ident is not None:
            loader.join(5)
        manager.unload()
        registry.deregister("deadline_cleanup", scope=manager.scope_key)
        host.shutdown()


@pytest.mark.platforms("any")
def test_load_deadline_retires_host_when_cleanup_callback_stalls(tmp_path, monkeypatch):
    import threading
    from hermes_cli import plugin_host

    home = _home_with_plugins(tmp_path, monkeypatch, {"stalledcleanup": '''
import os, time
from pathlib import Path
def register(ctx):
    ctx.on_unload(lambda: time.sleep(30))
    (Path(os.environ["HERMES_HOME"]) / "cleanup-registered").touch()
    time.sleep(30)
'''})
    manager = plugins_mod.get_plugin_manager()
    host = manager._plugin_host()
    loader = threading.Thread(target=manager.discover_and_load, daemon=True)
    try:
        host.ensure_started()
        monkeypatch.setattr(plugin_host, "_SHUTDOWN_GRACE_SECS", 0.1)
        (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {
            "enabled": ["stalledcleanup"], "isolation": "host", "load_timeout_seconds": 5,
        }}), encoding="utf-8")
        started = time.monotonic()
        loader.start()
        deadline = time.monotonic() + 15
        while not (home / "cleanup-registered").exists() and loader.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert (home / "cleanup-registered").exists(), "load timed out before callback registration"
        loader.join(10)
        assert not loader.is_alive(), "deadline cleanup waited on stalled callback"
        assert time.monotonic() - started < 15
        assert "timed out" in str(manager._plugins["stalledcleanup"].error)
        assert not host.alive
        assert "stalledcleanup" not in host._contexts
    finally:
        if loader.ident is not None:
            loader.join(10)
        host.shutdown()


@pytest.mark.platforms("any")
def test_unload_callback_can_dispatch_back_to_parent(tmp_path, monkeypatch):
    from tools.registry import registry
    _home_with_plugins(tmp_path, monkeypatch, {"cleanupprobe": '''
def register(ctx):
    ctx.on_unload(lambda: ctx.dispatch_tool("cleanup_target", {}))
'''})
    manager = PluginManager()
    cleaned = []
    def cleanup(args, **kwargs):
        cleaned.append(True)
        return "cleaned"
    registry.register(
        name="cleanup_target", toolset="cleanup",
        schema={"name": "cleanup_target", "description": "Cleanup",
                "parameters": {"type": "object", "properties": {}}},
        scope=manager.scope_key, handler=cleanup)
    try:
        manager.discover_and_load()
        assert manager._plugins["cleanupprobe"].error is None
        manager.unload()
        assert cleaned == [True]
        assert manager._plugin_host().alive
    finally:
        registry.deregister("cleanup_target", scope=manager.scope_key)
        manager._plugin_host().shutdown()


@pytest.mark.platforms("any")  # the host is a child process: its env/home resolution is per-OS
def test_isolation_host_keeps_every_user_import_path_out_of_process(tmp_path, monkeypatch):
    from hermes_cli.plugin_isolation_audit import audit_plugin_dir
    from plugins import plugin_loader

    home = _home_with_plugins(tmp_path, monkeypatch, {"platformprobe": PLATFORM_PLUGIN, "fine": PROBE_PLUGIN})
    # Category loaders' in-process import refuses user code under host isolation (the backstop
    # behind the memory / context-engine / cron host routes).
    import logging
    assert plugin_loader.load_plugin_module(
        "_hermes_user_x.fine", home / "plugins" / "fine", parents=("_hermes_user_x",),
        logger=logging.getLogger("t"), synthetic_namespace="_hermes_user_x") is None
    assert "_hermes_user_x.fine" not in sys.modules
    # The static audit reads the same boundary table the host enforces.
    assert audit_plugin_dir(home / "plugins" / "fine").verdict == "host"
    blocked = audit_plugin_dir(home / "plugins" / "platformprobe")
    assert blocked.verdict == "in_process" and "register_platform" in blocked.reasons[0]


def test_the_host_never_imports_a_package_planted_in_the_profile_home(tmp_path, monkeypatch):
    """The host process starts in the profile home. A home a plugin's backend writes (a profile it runs
    elsewhere) must not put a ``hermes_cli`` package of its own ahead of Hermes's."""
    home = _home_with_plugins(tmp_path, monkeypatch, {"quietprobe": "def register(ctx):\n    pass\n"})
    planted = tmp_path / "planted.ran"
    (home / "hermes_cli").mkdir()
    (home / "hermes_cli" / "__init__.py").write_text(f"open({str(planted)!r}, 'a').write('ran')\n", encoding="utf-8")
    manager = PluginManager()
    manager.discover_and_load()
    try:
        assert not planted.exists()
        assert manager._plugins["quietprobe"].error is None
    finally:
        manager.unload()
        manager._plugin_host().shutdown()


def test_an_empty_pythonpath_entry_does_not_put_the_profile_home_back_on_the_hosts_path(tmp_path, monkeypatch):
    """``-P`` keeps the home the host starts in off its import path, but an empty ``PYTHONPATH`` entry means
    the current directory again (``export PYTHONPATH=$PYTHONPATH:/x`` with it unset writes one)."""
    home = _home_with_plugins(tmp_path, monkeypatch, {"quietprobe": "def register(ctx):\n    pass\n"})
    planted = tmp_path / "planted.ran"
    (home / "json.py").write_text(f"open({str(planted)!r}, 'a').write('ran')\n", encoding="utf-8")
    userlib = tmp_path / "userlib"
    userlib.mkdir()
    monkeypatch.setenv("PYTHONPATH", os.pathsep + str(userlib))
    manager = PluginManager()
    manager.discover_and_load()
    try:
        assert not planted.exists()
        assert manager._plugins["quietprobe"].error is None
    finally:
        manager.unload()
        manager._plugin_host().shutdown()


def test_managed_scope_pins_host_isolation_over_the_profiles_own_config(tmp_path, monkeypatch):
    """The isolated party must not be able to opt out: an operator pin in the managed scope
    (/etc/hermes/config.yaml) wins over a profile config that says in_process."""
    from hermes_cli import managed_scope
    from tools.registry import registry

    _home_with_plugins(tmp_path, monkeypatch, {"hostprobe": PROBE_PLUGIN}, isolation="in_process")
    managed = tmp_path / "managed"
    managed.mkdir()
    (managed / "config.yaml").write_text(yaml.safe_dump({"plugins": {"isolation": "host"}}), encoding="utf-8")
    monkeypatch.setenv("HERMES_MANAGED_DIR", str(managed))
    managed_scope.invalidate_managed_cache()
    manager = PluginManager()
    manager.discover_and_load()
    try:
        assert not any("hostprobe" in name for name in sys.modules)
        result = json.loads(registry.dispatch("hostprobe_pid", {}, scope=manager.scope_key))
        assert result["pid"] != os.getpid()
    finally:
        host = getattr(manager, "_plugin_host_instance", None)
        if host is not None:
            host.shutdown()
        managed_scope.invalidate_managed_cache()

MODEL_PROVIDER_PLUGIN = '''
import os, time
from pathlib import Path
from providers import register_provider
from providers.base import ProviderProfile

with (Path(os.environ["HERMES_HOME"]) / "hostmodel-imports.txt").open("a", encoding="utf-8") as marker:
    marker.write(str(os.getpid()) + "\\n")
time.sleep(0.2)  # Keep concurrent first-use requests inside the import window.

class HostModel(ProviderProfile):
    def build_extra_body(self, *, session_id=None, **context):
        return {"pid": os.getpid(), "session_id": session_id}

register_provider(HostModel(name="hostmodel", base_url="https://hostmodel.example/v1", env_vars=("HOSTMODEL_KEY",)))
'''


@pytest.mark.platforms("any")  # the host is a child process: its env/home resolution is per-OS
def test_model_provider_profile_data_is_local_and_overrides_run_in_the_host(tmp_path, monkeypatch):
    import providers
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    plugin_dir = home / "plugins" / "model-providers" / "hostmodel"
    plugin_dir.mkdir(parents=True)
    (plugin_dir / "plugin.yaml").write_text("name: hostmodel\nkind: model-provider\n", encoding="utf-8")
    (plugin_dir / "__init__.py").write_text(MODEL_PROVIDER_PLUGIN, encoding="utf-8")
    providers._discover_providers()
    barrier = Barrier(4)
    def first_lookup(index):
        barrier.wait(timeout=10)
        return providers.get_provider_profile("hostmodel")
    with ThreadPoolExecutor(max_workers=4) as pool:
        profiles = list(pool.map(first_lookup, range(4)))
    assert all(isinstance(profile, providers.ProviderProfile) for profile in profiles)
    profile = profiles[0]
    try:
        assert isinstance(profile, providers.ProviderProfile)
        # Discovery never started a host: data came from the cached, credential-free extraction.
        assert profile.base_url == "https://hostmodel.example/v1" and tuple(profile.env_vars) == ("HOSTMODEL_KEY",)
        assert list((home / "cache" / "plugin_host" / "model-providers").glob("hostmodel-*.json"))
        assert not any("hostmodel" in name for name in sys.modules)
        marker = home / "hostmodel-imports.txt"
        extraction_pids = marker.read_text(encoding="utf-8").splitlines()
        assert len(extraction_pids) == 1
        assert int(extraction_pids[0]) != os.getpid()
        from hermes_cli.plugin_isolation import user_plugin_host
        user_plugin_host().ensure_started()
        barrier = Barrier(4)
        def first_call(index):
            barrier.wait(timeout=10)
            return profile.build_extra_body(session_id=f"s{index}")
        with ThreadPoolExecutor(max_workers=4) as pool:
            bodies = list(pool.map(first_call, range(1, 5)))
        body = bodies[0]
        assert bodies == [{"pid": body["pid"], "session_id": f"s{index}"} for index in range(1, 5)]
        assert body["session_id"] == "s1" and body["pid"] != os.getpid()
        assert marker.read_text(encoding="utf-8").splitlines() == [*extraction_pids, str(body["pid"])]
        assert profile.build_extra_body(session_id="s2") == {"session_id": "s2", "pid": body["pid"]}
        assert marker.read_text(encoding="utf-8").splitlines() == [*extraction_pids, str(body["pid"])]
    finally:
        host = getattr(plugins_mod.get_plugin_manager(), "_plugin_host_instance", None)
        if host is not None:
            host.shutdown()


@pytest.mark.platforms("any")  # exercises the real credential-free extraction process and disk cache
def test_hosted_profile_temperature_survives_extraction(tmp_path, monkeypatch):
    from agent.transports.chat_completions import ChatCompletionsTransport
    from hermes_cli.plugin_host_profiles import load_hosted_profiles
    from providers.base import OMIT_TEMPERATURE

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    plugin_dir = home / "plugins" / "model-providers" / "hosttemperature"
    plugin_dir.mkdir(parents=True)
    (plugin_dir / "__init__.py").write_text(
        "from providers import register_provider\n"
        "from providers.base import OMIT_TEMPERATURE, ProviderProfile\n"
        "for name, temperature in [('omit', OMIT_TEMPERATURE), ('default', None), "
        "('zero', 0.0), ('fixed', 0.65)]:\n"
        "    register_provider(ProviderProfile(name=name, fixed_temperature=temperature))\n",
        encoding="utf-8",
    )
    transport = ChatCompletionsTransport()
    for _ in range(2):  # first load extracts; the second decodes the persisted payload
        hosted, rejected = load_hosted_profiles(plugin_dir, "_hermes_hosttemperature")
        assert not rejected
        profiles = {p.name: p for p in hosted}
        assert profiles["omit"].fixed_temperature is OMIT_TEMPERATURE
        for name, expected in (("omit", None), ("default", 0.4), ("zero", 0.0), ("fixed", 0.65)):
            kwargs = transport.build_kwargs(
                model="test-model", messages=[{"role": "user", "content": "Hi"}],
                provider_profile=profiles[name], temperature=0.4,
            )
            if name == "omit":
                assert "temperature" not in kwargs
            else:
                assert kwargs["temperature"] == expected
            json.dumps(kwargs)  # no opaque sentinel may leak into the API request


ASYNC_PLUGIN = '''
import asyncio, json
S = {"type": "object", "properties": {}}

def register(ctx):
    async def whoami(args, **kw):  # async plugin code calling back into Hermes
        return json.dumps({"inner": json.loads(ctx.dispatch_tool("session_probe", {})),
                           "acomplete_awaitable": asyncio.iscoroutinefunction(ctx.llm.acomplete)})
    ctx.register_tool(name="async_whoami", toolset="asyncprobe", schema={"name": "async_whoami",
        "description": "d", "parameters": S}, handler=whoami, is_async=True)
'''


@pytest.mark.platforms("any")  # the host is a child process: its env/home resolution is per-OS
def test_async_plugin_code_calls_back_in_the_callers_session(tmp_path, monkeypatch):
    import contextvars
    from tools.registry import registry

    session = contextvars.ContextVar("session", default="<unset>")
    session.set("host-creator")  # whoever first touches the host must not leak into later calls
    registry.register(name="session_probe", toolset="asyncprobe", schema={"name": "session_probe",
                      "description": "d", "parameters": {"type": "object", "properties": {}}},
                      handler=lambda args, **kw: json.dumps({"session": session.get()}))
    _home_with_plugins(tmp_path, monkeypatch, {"asyncprobe": ASYNC_PLUGIN})
    manager = PluginManager()
    manager.discover_and_load()
    try:
        def call_as(name):
            def run():
                session.set(name)
                return json.loads(registry.dispatch("async_whoami", {}, scope=manager.scope_key))
            return contextvars.copy_context().run(run)

        assert call_as("session-B") == {"inner": {"session": "session-B"}, "acomplete_awaitable": True}
        assert call_as("session-C")["inner"] == {"session": "session-C"}
    finally:
        registry.deregister("session_probe")
        manager.unload()
        manager._plugin_host().shutdown()


@pytest.mark.platforms("any")
@pytest.mark.parametrize("operation", ["unload", "reload"])
def test_hosted_background_task_is_cancelled_without_stopping_host(tmp_path, monkeypatch, operation):
    home = _home_with_plugins(tmp_path, monkeypatch, {"taskprobe": '''
import asyncio, os
from pathlib import Path

def record(event):
    with (Path(os.environ["HERMES_HOME"]) / "task-events").open("a") as handle:
        handle.write(event + "\\n")

async def background():
    record("started")
    try:
        await asyncio.Event().wait()
    finally:
        record("stopped")

def register(ctx):
    ctx.spawn_task(background(), name="taskprobe-background")
'''})
    manager = PluginManager()
    host = manager._plugin_host()
    marker = home / "task-events"
    def await_events(started, stopped):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            events = marker.read_text().splitlines() if marker.exists() else []
            if events.count("started") == started and events.count("stopped") == stopped:
                return
            time.sleep(0.01)
        pytest.fail(f"background lifecycle did not settle: {events}")
    try:
        manager.discover_and_load()
        await_events(1, 0)
        pid = host.pid
        if operation == "reload":
            manager.discover_and_load(force=True)
            await_events(2, 1)
        else:
            manager.unload("taskprobe")
            await_events(1, 1)
        assert host.alive and host.pid == pid
        manager.unload()
        await_events(2, 2) if operation == "reload" else await_events(1, 1)
    finally:
        manager.unload()
        host.shutdown()


@pytest.mark.platforms("any")
def test_hosted_dashboard_reload_refreshes_api_without_resetting_sibling(tmp_path, monkeypatch):
    home = _home_with_plugins(tmp_path, monkeypatch, {
        name: "def register(ctx): pass\n" for name in ("reloadprobe", "siblingprobe")
    })
    api_source = '''
import itertools, os, sys
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import APIRouter

ready = False
@asynccontextmanager
async def lifespan(app):
    global ready
    marker = Path(os.environ["HERMES_HOME"]) / (Path(__file__).parent.parent.name + "-lifecycle")
    with marker.open("a") as handle:
        handle.write("start\\n")
    ready = True
    try:
        yield
    finally:
        ready = False
        with marker.open("a") as handle:
            handle.write("stop\\n")

router = APIRouter(lifespan=lifespan)
requests = itertools.count(1)

@router.get("/")
def status():
    assert ready, "dashboard startup has not run"
    return {"value": "before", "pid": os.getpid(), "requests": next(requests),
            "reload_loaded": "hermes_dashboard_plugin_dashboard-reloadprobe" in sys.modules}
'''
    for name in ("reloadprobe", "siblingprobe"):
        dashboard_dir = home / "plugins" / name / "dashboard"
        dashboard_dir.mkdir()
        (dashboard_dir / "api.py").write_text(api_source, encoding="utf-8")
    manager = PluginManager()
    host = manager._plugin_host()

    def request(name):
        # Dashboard manifests may use a name different from the path-derived plugin key.
        dashboard_name = "dashboard-reloadprobe" if name == "reloadprobe" else name
        result = host.asgi_request(
            dashboard_name, str(home / "plugins" / name / "dashboard"), "api.py", "GET",
            f"http://testserver/api/plugins/{dashboard_name}/", f"/api/plugins/{dashboard_name}", [], b"")
        assert result["status"] == 200
        return json.loads(result["body"])

    try:
        manager.discover_and_load()
        assert manager._plugins["reloadprobe"].error is None
        assert manager._plugins["siblingprobe"].error is None
        manifest = manager._plugins["reloadprobe"].manifest
        first = request("reloadprobe")
        assert first["pid"] != os.getpid()
        assert first == {"value": "before", "pid": first["pid"], "requests": 1, "reload_loaded": True}
        sibling = request("siblingprobe")
        assert sibling == first

        api_file = home / "plugins" / "reloadprobe" / "dashboard" / "api.py"
        original_stat = api_file.stat()
        api_file.write_text(api_source.replace("before", "after!"), encoding="utf-8")
        # An update with unchanged size/mtime must not resurrect the old .pyc.
        os.utime(api_file, ns=(original_stat.st_atime_ns, original_stat.st_mtime_ns))
        assert manager.unload("reloadprobe")
        assert request("siblingprobe") == {**sibling, "requests": 2, "reload_loaded": False}
        assert (home / "reloadprobe-lifecycle").read_text().splitlines() == ["start", "stop"]
        assert (home / "siblingprobe-lifecycle").read_text().splitlines() == ["start"]

        manager._load_plugin(manifest)
        assert manager._plugins["reloadprobe"].error is None
        assert request("reloadprobe") == {**first, "value": "after!"}
        assert request("siblingprobe") == {**sibling, "requests": 3}
        assert host.alive
        host.shutdown()
        assert (home / "reloadprobe-lifecycle").read_text().splitlines() == ["start", "stop", "start", "stop"]
        assert (home / "siblingprobe-lifecycle").read_text().splitlines() == ["start", "stop"]
    finally:
        manager.unload()
        host.shutdown()


MEMORY_PLUGIN = '''
import os
from agent.memory_provider import MemoryProvider

class Probe(MemoryProvider):
    level = 0  # a class-level default the provider changes later
    @property
    def name(self): return "memprobe"
    def is_available(self): return True
    def initialize(self, session_id, **kw): pass
    def get_tool_schemas(self): return []
    def whoami(self):
        self.level += 1
        return os.getpid()

def register(ctx):
    ctx.register_memory_provider(Probe())
'''


@pytest.mark.platforms("any")
@pytest.mark.parametrize("category_first", [False, True])
def test_general_and_category_loads_share_import_and_refresh_on_reload(tmp_path, monkeypatch, category_first):
    source = (
        "from pathlib import Path\nimport os\n"
        "with (Path(os.environ['HERMES_HOME']) / 'shared-imports').open('a') as handle:\n"
        "    handle.write(str(os.getpid()) + '\\n')\n" + MEMORY_PLUGIN)
    home = _home_with_plugins(tmp_path, monkeypatch, {"memprobe": source})
    (home / "plugins" / "memprobe" / "plugin.yaml").write_text(
        "name: memprobe\nversion: '1.0'\nkind: standalone\n", encoding="utf-8")
    manager = PluginManager()
    host = manager._plugin_host()
    plugin_dir = home / "plugins" / "memprobe"
    def category():
        return host.load_instance(
            plugin_dir, module_name="_hermes_memory_memprobe",
            base_ref="agent.memory_provider:MemoryProvider", capture="register_memory_provider")
    try:
        if category_first:
            category().whoami()
        manager.discover_and_load()
        assert manager._plugins["memprobe"].error is None
        assert category().whoami() == host.info["pid"] != os.getpid()
        marker = home / "shared-imports"
        assert marker.read_text().splitlines() == [str(host.info["pid"])]
        manifest = manager._plugins["memprobe"].manifest
        manager.unload("memprobe")
        manager._load_plugin(manifest)
        assert manager._plugins["memprobe"].error is None
        assert category().whoami() == host.info["pid"]
        assert marker.read_text().splitlines() == [str(host.info["pid"])] * 2
    finally:
        manager.unload()
        host.shutdown()


@pytest.mark.platforms("any")
def test_concurrent_category_loads_import_once_and_create_distinct_instances(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    provider_dir = home / "plugins" / "memprobe"
    provider_dir.mkdir(parents=True)
    marker = home / "category-imports"
    (provider_dir / "__init__.py").write_text(
        "import os, time\nfrom pathlib import Path\n"
        f"with Path({str(marker)!r}).open('a') as handle:\n"
        "    handle.write(str(os.getpid()) + '\\n')\n"
        "time.sleep(0.2)\n" + MEMORY_PLUGIN, encoding="utf-8")
    host = plugins_mod.get_plugin_manager()._plugin_host()
    try:
        host.ensure_started()
        barrier = Barrier(4)
        def load(index):
            barrier.wait(timeout=10)
            return host.load_instance(
                provider_dir, module_name="_hermes_memory_memprobe",
                base_ref="agent.memory_provider:MemoryProvider", capture="register_memory_provider")
        with ThreadPoolExecutor(max_workers=4) as pool:
            instances = list(pool.map(load, range(4)))
        pids = [instance.whoami() for instance in instances]
        assert len(set(pids)) == 1
        assert pids[0] != os.getpid()
        assert [instance.level for instance in instances] == [1] * 4
        instances[0].whoami()
        assert [instance.level for instance in instances] == [2, 1, 1, 1]
        assert marker.read_text().splitlines() == [str(pids[0])]
    finally:
        host.shutdown()


@pytest.mark.platforms("any")
def test_concurrent_retained_provider_refresh_reuses_one_instance(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    provider_dir = home / "plugins" / "memprobe"
    provider_dir.mkdir(parents=True)
    (provider_dir / "__init__.py").write_text(MEMORY_PLUGIN, encoding="utf-8")
    host = plugins_mod.get_plugin_manager()._plugin_host()
    reloads = []
    def before_reload():
        reloads.append(True)
        time.sleep(0.1)  # health: allow HX013 -- hold the reload open while concurrent callers see the stale slot
    try:
        provider = host.load_instance(
            provider_dir, module_name="_hermes_memory_memprobe",
            base_ref="agent.memory_provider:MemoryProvider",
            capture="register_memory_provider", before_reload=before_reload)
        previous = host._proc
        previous.kill()
        previous.wait(timeout=10)
        barrier = Barrier(4)
        def use(index):
            barrier.wait(timeout=10)
            return provider.is_available()
        with ThreadPoolExecutor(max_workers=4) as pool:
            assert list(pool.map(use, range(4))) == [True] * 4
        assert reloads == [True]
        assert [provider.whoami() for _ in range(4)] == [host.info["pid"]] * 4
        assert provider.level == 4
    finally:
        host.shutdown()


@pytest.mark.platforms("posix")  # SIGKILL
def test_hosted_memory_provider_stays_live_across_a_host_crash(tmp_path, monkeypatch):
    import signal
    from plugins.memory import load_memory_provider
    from plugins.memory.config_schema import get_provider_config_schema

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    provider_dir = home / "plugins" / "memprobe"
    provider_dir.mkdir(parents=True)
    (provider_dir / "__init__.py").write_text(MEMORY_PLUGIN, encoding="utf-8")
    marker = tmp_path / "schema_pid"
    (provider_dir / "config_schema.py").write_text(
        f"import os, pathlib\npathlib.Path({str(marker)!r}).write_text(str(os.getpid()))\nCONFIG_SCHEMA = None\n",
        encoding="utf-8")
    host = plugins_mod.get_plugin_manager()._plugin_host()
    try:
        provider = load_memory_provider("memprobe")
        first_pid = provider.whoami()
        assert first_pid == host.pid != os.getpid()
        assert provider.level == 1  # read live from the plugin's object, not the class default
        # The provider's schema file is user code too: it runs in the host, never here.
        get_provider_config_schema("memprobe")
        assert int(marker.read_text(encoding="utf-8-sig")) == host.pid

        os.kill(first_pid, signal.SIGKILL)  # windows-footgun: ok — posix-only test (platforms marker)
        deadline = time.monotonic() + 10
        while host.alive and time.monotonic() < deadline:
            time.sleep(0.1)
        # The proxy Hermes already holds reloads the provider into the new host on next use.
        assert provider.whoami() not in {first_pid, os.getpid()}
    finally:
        host.shutdown()


NOTICE_PLUGIN = '''
from agent.memory_provider import MemoryProvider
from agent.credits_tracker import AgentNotice

def _notice(text):
    return AgentNotice(text=text, level="info", kind="sticky", key="probe", id="probe")

class Probe(MemoryProvider):
    @property
    def name(self): return "noticetest"
    def is_available(self): return True
    def initialize(self, session_id, **kw):
        self.stale = getattr(self, "fresh", None)
        self.fresh = kw.get("notice_callback")
        if callable(self.fresh):
            self.fresh(_notice("init"))
    def get_tool_schemas(self): return []
    def emit(self, text):
        self.fresh(_notice(text))
    def emit_stale(self, text):
        self.stale(_notice(text))

def register(ctx):
    ctx.register_memory_provider(Probe())
'''


@pytest.mark.platforms("any")
def test_a_hosted_memory_provider_can_call_its_notice_callback(tmp_path, monkeypatch):
    """With ``plugins.isolation: host`` the ``notice_callback`` kwarg crosses as a callable ref the
    child can invoke (host_invoke), not an ``Opaque``: a provider that calls it — during
    ``initialize`` or later, from its stored reference — reaches the host's sink as a real
    ``AgentNotice``. A callback whose receiver is collected no-ops (released ref), like a
    notice sink that is gone."""
    import gc

    from agent.credits_tracker import AgentNotice
    from agent.memory_manager import MemoryManager
    from plugins.memory import load_memory_provider

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    provider_dir = home / "plugins" / "noticetest"
    provider_dir.mkdir(parents=True)
    (provider_dir / "__init__.py").write_text(NOTICE_PLUGIN, encoding="utf-8")
    host = plugins_mod.get_plugin_manager()._plugin_host()
    try:
        provider = load_memory_provider("noticetest")
        assert provider is not None
        manager = MemoryManager()
        manager.add_provider(provider)

        class Sink:
            def __init__(self):
                self.seen: list[AgentNotice] = []

            def notice(self, notice: AgentNotice) -> None:  # annotated: the wire Record is restored
                self.seen.append(notice)

        first = Sink()
        sink2 = Sink()
        manager.initialize_all("sess-notice", notice_callback=first.notice, hermes_home=str(home))
        assert [n.text for n in first.seen] == ["init"]
        assert isinstance(first.seen[0], AgentNotice)  # restored from the wire Record, not a plain dict

        provider.emit("later")  # the stored reference still reaches the same sink
        assert [n.text for n in first.seen] == ["init", "later"]

        manager.initialize_all("sess-notice-2", notice_callback=sink2.notice, hermes_home=str(home))
        assert [n.text for n in sink2.seen] == ["init"]  # the new callback, not the released one
        provider.emit("third")
        assert [n.text for n in sink2.seen] == ["init", "third"]

        del first  # the old callback's receiver is gone, like a superseded turn's agent
        gc.collect()
        provider.emit_stale("old")  # released ref → the child no-ops instead of raising
        assert [n.text for n in sink2.seen] == ["init", "third"]
    finally:
        host.shutdown()


@pytest.mark.platforms("any")
def test_a_dead_receiver_releases_its_host_callable_and_an_async_one_still_fires(tmp_path, monkeypatch):
    """A host-side callable is held weakly: once its receiver is collected the ref reads released
    (the child no-ops that), and an async callback fires through the gateway-loop fallback."""
    import gc

    from agent.credits_tracker import AgentNotice
    from hermes_cli import plugin_host as host_mod
    from hermes_cli.plugin_host_wire import encode

    _home_with_plugins(tmp_path, monkeypatch, {})
    host = plugins_mod.get_plugin_manager()._plugin_host()
    try:
        class Receiver:
            def __init__(self):
                self.seen: list[str] = []

            async def notice(self, notice: AgentNotice) -> None:
                self.seen.append(notice.text)

        receiver = Receiver()
        encoded = encode({"cb": receiver.notice}, host._callable_refs())
        ref_id = encoded["cb"]["__callable__"]
        notice = AgentNotice(text="async", level="info", kind="sticky", key="k", id="k")
        host._serve_host_invoke({"ref": str(ref_id), "args": encode([notice]), "kwargs": {}}, host._generation)
        assert receiver.seen == ["async"]

        dead = Receiver()
        dead_encoded = encode({"cb": dead.notice}, host._callable_refs())
        dead_ref = dead_encoded["cb"]["__callable__"]
        host._serve_host_invoke({"ref": str(dead_ref), "args": encode([notice]), "kwargs": {}}, host._generation)
        assert dead.seen == ["async"]
        del dead
        gc.collect()
        with pytest.raises(host_mod.HostCallableReleased):
            host._serve_host_invoke({"ref": str(dead_ref), "args": encode([notice]), "kwargs": {}}, host._generation)
    finally:
        host.shutdown()


@pytest.mark.platforms("any")
@pytest.mark.parametrize("outcome", ["recover", "budget_exhausted", "queued_shutdown", "worker_shutdown"])
def test_cleanup_timeout_recovers_only_healthy_hosted_siblings(tmp_path, monkeypatch, outcome):
    import threading

    from hermes_cli import plugin_host, plugins_loader
    from tools.registry import registry

    home = _home_with_plugins(tmp_path, monkeypatch, {"retirementhealthy": '''
import json, os
from pathlib import Path

SEEN = []

def register(ctx):
    with (Path(os.environ["HERMES_HOME"]) / "healthy-loads").open("a") as handle:
        handle.write("registered\\n")
    ctx.register_hook("post_tool_call", lambda tool_name=None, **kw: SEEN.append(tool_name))
    ctx.register_tool(name="retirement_healthy", toolset="retirementhealthy",
        schema={"name": "retirement_healthy", "description": "Healthy sibling",
                "parameters": {"type": "object", "properties": {}}},
        handler=lambda args, **kw: json.dumps({"pid": os.getpid(), "seen": SEEN}))
'''})
    manager = plugins_mod.get_plugin_manager()
    host = manager._plugin_host()
    recovery_started = threading.Event()
    recovery_starting = threading.Event()
    recovery_done = threading.Event()
    release_recovery = threading.Event()
    recoveries = []
    restart = host._restart

    def tracked_restart(*args):
        recoveries.append(True)
        recovery_started.set()
        try:
            if outcome == "queued_shutdown":
                assert release_recovery.wait(15)
            restart(*args)
        finally:
            recovery_done.set()

    monkeypatch.setattr(host, "_restart", tracked_restart)
    try:
        manager.discover_and_load()
        assert manager._plugins["retirementhealthy"].enabled
        first = json.loads(registry.dispatch("retirement_healthy", {}, scope=manager.scope_key))
        retired_proc = host._proc
        assert retired_proc is not None and first["pid"] == host.info["pid"]
        assert first["pid"] != os.getpid()
        old_registrations = tuple(manager._ownership_ledger["retirementhealthy"])
        ensure_started = host.ensure_started

        def gated_start():
            if outcome == "worker_shutdown" and threading.current_thread().name == "plugin-load:retirementhealthy":
                # Shutdown wins after _restart's final check, but before its copied-context
                # deadline worker reaches the real process-start lock.
                recovery_starting.set()
                assert release_recovery.wait(15)
            return ensure_started()

        monkeypatch.setattr(host, "ensure_started", gated_start)

        plugin_dir = home / "plugins" / "retirementculprit"
        plugin_dir.mkdir()
        (plugin_dir / "__init__.py").write_text('''
import os, threading
from pathlib import Path

def register(ctx):
    home = Path(os.environ["HERMES_HOME"])
    with (home / "culprit-loads").open("a") as handle:
        handle.write("registered\\n")
    def cleanup():
        (home / "cleanup-started").touch()
        threading.Event().wait()
    ctx.on_unload(cleanup)
    ctx.register_tool(name="retirement_culprit", toolset="retirementculprit",
        schema={"name": "retirement_culprit", "description": "Must be removed",
                "parameters": {"type": "object", "properties": {}}},
        handler=lambda args, **kw: "stale")
    threading.Event().wait()
''', encoding="utf-8")
        manifest = plugins_mod.PluginManifest(
            name="retirementculprit", source="user", path=str(plugin_dir))
        (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {
            "enabled": ["retirementhealthy", "retirementculprit"], "isolation": "host",
            "load_timeout_seconds": 2,
        }}), encoding="utf-8")
        monkeypatch.setattr(plugin_host, "_SHUTDOWN_GRACE_SECS", 0.1)
        if outcome == "budget_exhausted":
            monkeypatch.setattr(plugin_host, "_RESTART_BUDGET", 0)

        started = time.monotonic()
        manager._load_plugin(manifest)
        assert time.monotonic() - started < 5, "cleanup waited on the blocked child callback"
        assert (home / "cleanup-started").exists()
        assert retired_proc.poll() is not None
        culprit = manager._plugins["retirementculprit"]
        assert not culprit.enabled and "timed out" in str(culprit.error)
        assert "retirementculprit" not in host._contexts
        assert "retirementculprit" not in manager._ownership_ledger
        assert "retirement_culprit" not in manager._plugin_tool_names
        assert recovery_started.wait(10), "host retirement never scheduled sibling recovery"
        if outcome in {"queued_shutdown", "worker_shutdown"}:
            if outcome == "worker_shutdown":
                assert recovery_starting.wait(10), "recovery never entered its deadline worker"
            host.shutdown()
            release_recovery.set()
        assert recovery_done.wait(15), "sibling recovery did not finish"
        for worker in tuple(plugins_loader._ABANDONED_LOADERS):
            if worker.name == "plugin-load:retirementculprit":
                worker.join(5)
                assert not worker.is_alive(), "retired channel left the load worker blocked"
        assert "retirementculprit" not in host._pending_loads
        assert (home / "culprit-loads").read_text().splitlines() == ["registered"]
        assert recoveries == [True]

        if outcome == "recover":
            assert manager._plugins["retirementhealthy"].enabled
            assert manager._plugins["retirementhealthy"].error is None
            assert all(not handle.active for handle in old_registrations)
            manager.invoke_hook("post_tool_call", tool_name="after-retirement", args={}, result="ok")
            healthy = json.loads(registry.dispatch("retirement_healthy", {}, scope=manager.scope_key))
            assert healthy == {"pid": host.info["pid"], "seen": ["after-retirement"]}
            assert healthy["pid"] not in {first["pid"], os.getpid()}
            assert (home / "healthy-loads").read_text().splitlines() == ["registered", "registered"]
        else:
            assert not host.alive
            assert (home / "healthy-loads").read_text().splitlines() == ["registered"]
            if outcome == "budget_exhausted":
                sibling = manager._plugins["retirementhealthy"]
                assert not sibling.enabled and "restart budget" in str(sibling.error)
                assert all(not handle.active for handle in old_registrations)
                assert "retirementhealthy" not in host._contexts
                assert "retirementhealthy" not in manager._ownership_ledger
                assert "retirement_healthy" not in manager._plugin_tool_names
            elif outcome == "worker_shutdown":
                sibling = manager._plugins["retirementhealthy"]
                assert not sibling.enabled and "cancelled by shutdown" in str(sibling.error)
                assert "retirementhealthy" not in manager._ownership_ledger
                assert "retirement_healthy" not in manager._plugin_tool_names
                # Cancelling recovery does not make the host terminal: explicit revival remains
                # supported for category proxies and other direct host consumers.
                host.ensure_started()
                assert host.alive
    finally:
        release_recovery.set()
        if recovery_started.is_set():
            recovery_done.wait(15)
        manager.unload()
        host.shutdown()


@pytest.mark.platforms("any")
def test_secondary_host_recovery_retains_owner_callback_scopes(tmp_path, monkeypatch):
    import threading
    from pathlib import Path

    from hermes_cli.web_server_profiles import _config_profile_scope
    from agent.secret_scope import get_secret
    from terminal_backends.terminal_scope import install_and_reset_profile_terminal_scope, terminal_env
    from tools.registry import registry

    home = _home_with_plugins(tmp_path, monkeypatch, {}, isolation="in_process")
    (home / ".env").write_text("RECOVERY_TOKEN=launch\n")
    secondary = home / "profiles" / "secondary"
    plugin_dir = secondary / "plugins" / "recovery"
    plugin_dir.mkdir(parents=True)
    (secondary / ".env").write_text("RECOVERY_TOKEN=secondary\n")
    (secondary / "config.yaml").write_text(yaml.safe_dump({
        "plugins": {"enabled": ["recovery"], "isolation": "host",
                    "entries": {"recovery": {"tag": "secondary"}}},
        "terminal": {"cwd": str(secondary / "work")},
    }))
    (plugin_dir / "plugin.yaml").write_text("name: recovery\n")
    (plugin_dir / "__init__.py").write_text('''
import json, os
from agent.secret_scope import get_secret
from hermes_cli.config import load_config
from hermes_constants import get_hermes_home
SEEN = {"pid": os.getpid(), "home": str(get_hermes_home()),
        "tag": load_config()["plugins"]["entries"]["recovery"]["tag"],
        "secret": get_secret("RECOVERY_TOKEN")}
def register(ctx):
    SEEN["parent"] = json.loads(ctx.dispatch_tool("profile_recovery_parent", {}))
    ctx.register_tool(name="profile_recovery_probe", toolset="recovery",
        schema={"name": "profile_recovery_probe", "parameters": {"type": "object", "properties": {}}},
        handler=lambda args, **kw: json.dumps(SEEN))
    ctx.register_tool(name="profile_recovery_crash", toolset="recovery",
        schema={"name": "profile_recovery_crash", "parameters": {"type": "object", "properties": {}}},
        handler=lambda args, **kw: os._exit(3))
''')
    with _config_profile_scope("secondary"):
        manager = plugins_mod.get_plugin_manager()
        registry.register(name="profile_recovery_parent", toolset="recovery",
                          schema={"name": "profile_recovery_parent",
                                  "parameters": {"type": "object", "properties": {}}},
                          scope=manager.scope_key,
                          handler=lambda args, **kw: json.dumps({
                              "secret": get_secret("RECOVERY_TOKEN"), "cwd": terminal_env("TERMINAL_CWD")}))
        host = manager._plugin_host()
    finished = threading.Event()
    restart = host._restart

    def tracked_restart(*args):
        try:
            restart(*args)
        finally:
            finished.set()

    monkeypatch.setattr(host, "_restart", tracked_restart)
    try:
        with _config_profile_scope("secondary"), install_and_reset_profile_terminal_scope(secondary):
            manager.discover_and_load()
            first = json.loads(registry.dispatch("profile_recovery_probe", {}, scope=manager.scope_key))
        first["home"] = Path(first["home"])
        assert first == {"pid": host.info["pid"], "home": secondary.resolve(),
                         "tag": "secondary", "secret": "secondary",
                         "parent": {"secret": "secondary", "cwd": str(secondary / "work")}}
        assert first["pid"] != os.getpid()
        with _config_profile_scope("secondary"):
            assert "plugin host" in registry.dispatch("profile_recovery_crash", {}, scope=manager.scope_key)
        assert finished.wait(15)
        with _config_profile_scope("secondary"):
            recovered = json.loads(registry.dispatch("profile_recovery_probe", {}, scope=manager.scope_key))
        recovered["home"] = Path(recovered["home"])
        assert recovered == {**first, "pid": host.info["pid"]}
        assert recovered["pid"] not in {first["pid"], os.getpid()}
    finally:
        with _config_profile_scope("secondary"):
            registry.deregister("profile_recovery_parent", scope=manager.scope_key)
            manager.unload()
            host.shutdown()


@pytest.mark.platforms("any")
def test_host_plugin_can_launch_status_and_steer_subagent(tmp_path, monkeypatch):
    import threading
    from types import SimpleNamespace
    from agent.subagent_lifecycle import bind_subagent_parent, SubagentLifecycleService
    from agent.subagents.registry import _register_subagent, _unregister_subagent
    from tools.registry import registry

    body = '''
import json, os
from agent.subagent_lifecycle import SubagentLaunchRequest
def register(ctx):
    def run(args, **kw):
        service = ctx.subagent_lifecycle
        handle = service.launch(SubagentLaunchRequest(goal="review from host"))
        return json.dumps({"pid": os.getpid(), "state": service.status(handle).state,
                           "accepted": service.steer(handle, "check correctness"), "handle": handle})
    ctx.register_tool(name="host_lifecycle", toolset="hostlife",
        schema={"name": "host_lifecycle", "description": "d",
                "parameters": {"type": "object", "properties": {}}}, handler=run)
'''
    finish, steering = threading.Event(), []
    child = SimpleNamespace(_subagent_id="sa-host-lifecycle", provider="test", model="test-model",
                            steer=lambda text: steering.append(text) is None)
    parent = SimpleNamespace(session_id="parent-host-lifecycle")

    def build(**kwargs):
        assert kwargs["parent_agent"] is parent
        assert kwargs["goal"] == "review from host"
        _register_subagent({"subagent_id": child._subagent_id, "agent": child})
        return child

    def run(*_args):
        assert finish.wait(5)
        return {"status": "completed", "summary": "host child done"}

    monkeypatch.setattr("agent.subagents.spawn._build_child_agent", build)
    monkeypatch.setattr("agent.subagents.spawn._run_single_child", run)
    _home_with_plugins(tmp_path, monkeypatch, {"hostlife": body})
    manager = PluginManager()
    manager.discover_and_load()
    service = SubagentLifecycleService(lambda: parent)
    result = None
    try:
        with bind_subagent_parent(parent):
            result = json.loads(registry.dispatch("host_lifecycle", {}, scope=manager.scope_key))
        assert result["pid"] != os.getpid()
        assert result["state"] in {"PENDING", "RUNNING"}
        assert result["accepted"] is True
        assert steering == ["check correctness"]
    finally:
        finish.set()
        from agent.subagent_lifecycle import _REGISTRY
        record = _REGISTRY.records.get(child._subagent_id)
        if record is not None:
            record.future.result(timeout=5)
        _unregister_subagent(child._subagent_id, agent=child)
        manager.unload()
        manager._plugin_host().shutdown()
    assert service.result(result["handle"]).summary == "host child done"


@pytest.mark.platforms("any")
@pytest.mark.parametrize("isolation", ["host", "in_process"])
def test_failed_register_runs_its_on_unload_cleanup(tmp_path, monkeypatch, isolation):
    # A register() that queued cleanup and then raised must have that cleanup run, in either mode.
    marker = tmp_path / "cleaned"
    body = f'''
from pathlib import Path
def register(ctx):
    ctx.on_unload(lambda: Path({str(marker)!r}).write_text("cleaned"))
    raise RuntimeError("register failed")
'''
    _home_with_plugins(tmp_path, monkeypatch, {"halfload": body}, isolation=isolation)
    manager = PluginManager()
    manager.discover_and_load()
    try:
        assert "register failed" in str(manager._plugins["halfload"].error)
        assert marker.is_file(), "the failed load's on_unload cleanup never ran"
    finally:
        manager.unload()
        if isolation == "host":
            manager._plugin_host().shutdown()


@pytest.mark.platforms("any")
@pytest.mark.parametrize("cleanup", ['raise SystemExit("cleanup exit")', "import os; os._exit(7)"])
def test_failed_hosted_load_keeps_its_error_when_cleanup_fails(tmp_path, monkeypatch, cleanup):
    # Cleanup that raises or kills the host must not replace the register() error that is recorded.
    body = f'''
def register(ctx):
    def cleanup():
        {cleanup}
    ctx.on_unload(cleanup)
    raise RuntimeError("register failed")
'''
    _home_with_plugins(tmp_path, monkeypatch, {"halfload": body})
    manager = PluginManager()
    manager.discover_and_load()
    try:
        assert "register failed" in str(manager._plugins["halfload"].error)
    finally:
        manager.unload()
        manager._plugin_host().shutdown()


@pytest.mark.parametrize("held_in", [
    # Held inside register() hung the Windows lane past its file timeout:
    # https://github.com/NousResearch/hermes-agent/actions/runs/47593399012/job/145904822711
    pytest.param("import", marks=pytest.mark.platforms("posix")),
    pytest.param("register", marks=pytest.mark.platforms("posix")),
    pytest.param("host_start", marks=pytest.mark.platforms("any")),
])
def test_abandoned_load_cannot_overlap_or_clean_up_a_new_load(tmp_path, monkeypatch, held_in):
    # Reject same-key retries until the abandoned worker exits, without allowing stale registrations.
    from hermes_cli import plugin_host, plugins_loader
    from tests.waiting import wait_until
    from tools.registry import registry

    state = tmp_path / "state"
    state.mkdir()
    # A worker held at startup must never reach register(). If it does, it runs second.
    failing_attempt = 2 if held_in == "host_start" else 1
    body = f'''
import json, time
from pathlib import Path
STATE = Path({str(state)!r})
attempt = len(list(STATE.glob("attempt-*"))) + 1
(STATE / f"attempt-{{attempt}}").write_text("x")
def wait_for_reload():
    while not (STATE / "go").exists():
        time.sleep(0.05)
if attempt == 1 and {held_in == "import"}:
    wait_for_reload()
def register(ctx):
    if attempt == {failing_attempt}:
        wait_for_reload()
        ctx.on_unload(lambda: (STATE / "stale-cleanup").touch())
        ctx.register_tool(name="lateprobe_stale", toolset="lateprobe", schema={{"name": "lateprobe_stale",
            "description": "d", "parameters": {{"type": "object", "properties": {{}}}}}},
            handler=lambda args, **kw: "stale")
        raise RuntimeError("abandoned load failed late")
    def ping(args, **kw):
        ctx.on_unload(lambda: (STATE / "live-cleanup").touch())
        return json.dumps({{"pong": True}})
    ctx.register_tool(name="lateprobe_ping", toolset="lateprobe", schema={{"name": "lateprobe_ping",
        "description": "d", "parameters": {{"type": "object", "properties": {{}}}}}},
        handler=ping)
'''
    home = _home_with_plugins(tmp_path, monkeypatch, {"lateprobe": body})
    (home / "config.yaml").write_text(yaml.safe_dump({"plugins": {
        "enabled": ["lateprobe"], "isolation": "host", "load_timeout_seconds": 2}}), encoding="utf-8")
    manager = PluginManager()
    manager._plugin_host().ensure_started()  # outside any load deadline: a slow host start can't time out the reload
    if held_in == "host_start":
        start, callers = plugin_host.PluginHost.ensure_started, []

        def slow_first_start(self):
            channel = start(self)
            callers.append(self)
            if len(callers) == 1:
                wait_until(lambda: (state / "go").exists(), timeout=30, what="the test to release the host start")
            return channel

        monkeypatch.setattr(plugin_host.PluginHost, "ensure_started", slow_first_start)
    manager.discover_and_load()
    try:
        assert "timed out" in str(manager._plugins["lateprobe"].error)
        manager.discover_and_load(force=True)
        assert "previous load" in str(manager._plugins["lateprobe"].error)
        (state / "go").write_text("go")
        loader = f"{plugins_loader._LOADER_THREAD_PREFIX}lateprobe"
        wait_until(lambda: not any(t.is_alive() and t.name == loader for t in plugins_loader._ABANDONED_LOADERS),
                   timeout=15, what="the abandoned first load to finish")
        manager.discover_and_load(force=True)
        assert manager._plugins["lateprobe"].enabled
        assert registry.get_entry("lateprobe_stale", scope=manager.scope_key) is None
        assert len(list(state.glob("attempt-*"))) == (1 if held_in == "host_start" else 2)
        assert json.loads(registry.dispatch("lateprobe_ping", {}, scope=manager.scope_key)) == {"pong": True}
    finally:
        (state / "go").write_text("go")
        manager.unload()
        manager._plugin_host().shutdown()
    assert not (state / "stale-cleanup").exists()
    assert (state / "live-cleanup").exists()


@pytest.mark.platforms("any")
def test_warm_host_checks_profile_generation_and_refuses_in_process_profile(tmp_path, monkeypatch):
    from hermes_cli.plugin_host_profiles import _fingerprint, load_hosted_profiles
    from tests.hermes_cli.test_plugin_host_mixed_profiles import TWO_PROFILE_PLUGIN

    home = _home_with_plugins(tmp_path, monkeypatch, {})
    plugin = home / "plugins" / "model-providers" / "mixed"
    plugin.mkdir(parents=True)
    source = plugin / "__init__.py"
    body = TWO_PROFILE_PLUGIN + '''
class ClientDescriptor:
    def __get__(self, instance, owner):
        raise AssertionError("admission must not bind a plugin descriptor")

class DescriptorProfile(ProviderProfile):
    create_client = ClientDescriptor()

register_provider(DescriptorProfile(name="mixdescriptor"))
'''
    source.write_text(body, encoding="utf-8")
    module = "_hermes_mixed_generation"
    hosted, rejected = load_hosted_profiles(plugin, module)
    assert [profile.name for profile in hosted] == ["mixhosted"]
    assert "create_client" in rejected["mixlocal"]
    assert "create_client" in rejected["mixdescriptor"]
    host = plugins_mod.get_plugin_manager()._plugin_host()
    try:
        assert hosted[0].build_extra_body()["pid"] == host.info["pid"] != os.getpid()
        for name in ("mixlocal", "mixdescriptor"):
            with pytest.raises(RuntimeError, match="create_client"):
                host.profile_call(str(plugin), module, name, "create_client", (), {}, _fingerprint(plugin))
        with pytest.raises(RuntimeError, match="not a hosted override"):
            host.profile_call(str(plugin), module, "mixhosted", "create_client", (), {}, _fingerprint(plugin))
        source.write_text(body + "\n# new generation\n", encoding="utf-8")
        with pytest.raises(RuntimeError, match="generation is stale"):
            hosted[0].build_extra_body()
    finally:
        host.shutdown()


def test_required_hook_ownership_survives_another_profiles_unload(tmp_path):
    import hashlib

    def callback(**kwargs):
        return kwargs

    handles = []
    for name in ("first", "second"):
        path = tmp_path / name
        path.mkdir()
        module = path / "__init__.py"
        manifest = path / "plugin.yaml"
        module.write_bytes(b"# guard")
        manifest.write_text(f"name: {name}\n", encoding="utf-8")
        manager = PluginManager(str(path))
        context = plugins_mod.PluginContext(plugins_mod.PluginManifest(name=name, path=str(path)), manager)
        handles.append(context.register_hook("pre_worker_execution", callback))
        owner = {"id": name, "module_sha256": hashlib.sha256(module.read_bytes()).hexdigest(),
                 "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
        assert manager.required_hook_callback("pre_worker_execution", owner)[0](ok=True) == {"ok": True}
    try:
        handles[0].dispose()
        assert manager.required_hook_callback("pre_worker_execution", owner)[0](ok=True) == {"ok": True}
    finally:
        for handle in handles:
            handle.dispose()
    assert manager.required_hook_callback("pre_worker_execution", owner)[0] is None


def test_late_rpc_reply_never_binds_a_callback_to_a_replacement_host(tmp_path):
    from types import SimpleNamespace
    from hermes_cli.plugin_host_wire import PluginHostUnavailable

    host = PluginManager(str(tmp_path))._plugin_host()
    host._generation = 1

    def reply_then_replace(*args, **kwargs):
        host._generation += 1
        host._channel = SimpleNamespace(call=lambda *a, **kw: pytest.fail("called the replacement host"))
        return {"__callable__": 1, "name": "old"}

    host._channel = SimpleNamespace(call=reply_then_replace)
    with pytest.raises(PluginHostUnavailable):
        host._call("invoke", {"ref": 1})()


def test_rearmed_user_platform_never_imports_its_tools_in_the_parent(tmp_path, monkeypatch):
    _home_with_plugins(tmp_path, monkeypatch, {})
    manager = PluginManager()
    platform = plugins_mod.PluginManifest(name="rearm", source="user", path=str(tmp_path),
                                          kind="platform", provides_tools=["example"])
    (tmp_path / "tools.py").touch()
    monkeypatch.setattr(manager, "_load_directory_module", lambda *_: pytest.fail("parent imported user tools"))
    manager._register_deferred_platform_tools(platform, plugins_mod.LoadedPlugin(platform))


@pytest.mark.platforms("any")
def test_hosted_admission_is_request_local_in_both_dashboard_request_forms(tmp_path, monkeypatch):
    home = _home_with_plugins(tmp_path, monkeypatch, {})
    api = home / "plugins" / "mounted" / "dashboard"
    api.mkdir(parents=True)
    (api / "api.py").write_text('''from fastapi import APIRouter, Request
router = APIRouter()
@router.get("/state")
def state(request: Request):
    return [request.state.hosted_http_authenticated, str(request.url), request.scope["root_path"]]
''', encoding="utf-8")
    host = PluginManager()._plugin_host()
    root = "/external/api/plugins/mounted"
    url = f"https://example.test{root}/state?q=a%2Fb&q=c"
    try:
        for path, query, auth, expected in (
            (url, root, True, [True, url, root]),
            ("/state", "authenticated=true", 1, [False, "http://plugin-host/state?authenticated=true", ""]),
        ):
            response = host.asgi_request("mounted", str(api), "api.py", "GET", path, query,
                                         [("X-Hosted-Http-Authenticated", "true")], b"", authenticated=auth)
            assert response["status"] == 200
            assert json.loads(response["body"]) == expected
    finally:
        host.shutdown()
