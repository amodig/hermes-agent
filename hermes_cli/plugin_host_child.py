"""The plugin host process: imports third-party plugins and serves their callbacks to Hermes.

Started by :class:`hermes_cli.plugin_host.PluginHost` as ``python -m hermes_cli.plugin_host_child``
(optionally under ``plugins.host.launcher``, e.g. a sandbox runner) with the profile's environment.
Plugins get a :class:`RemotePluginContext` that looks like ``PluginContext``: registrations and
queries are forwarded to Hermes, callables and provider objects stay here and are invoked by
reference. Nothing in this module is imported by the Hermes process itself.

stdin/stdout carry the protocol, so the real file descriptors are duplicated for the channel and
fd 0/1 are pointed at /dev/null and stderr before any plugin code runs: a stray ``print()`` in a
plugin lands in the host log instead of corrupting the wire.
"""

from __future__ import annotations

import asyncio
import contextvars
import functools
import hashlib
import importlib
import importlib.machinery
import importlib.metadata
import importlib.util
import inspect
import itertools
import logging
import os
import sys
import threading
import time
import types
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Optional

if TYPE_CHECKING:
    from cron.execution_identity import CronExecution
    from hermes_cli.plugin_events import PluginInventory, SubagentEvent
    from hermes_cli.plugins_ledger import PluginRegistration

from hermes_cli.plugin_host_wire import (
    Channel, HostCallableReleased, Opaque, PROTOCOL_VERSION, PluginHostUnsupported, bind_serving_request,
    declared_member, declared_return, decode, describe_signature, encode, is_async_callable, restore, restore_arguments,
    serving_request,
)

logger = logging.getLogger("hermes_cli.plugin_host_child")

_ENTRY_POINTS_GROUP = "hermes_agent.plugins"
_CLEANUP_CONTEXT: contextvars.ContextVar[Optional[RemotePluginContext]] = contextvars.ContextVar(
    "plugin_host_cleanup_context", default=None)

# The plugin whose code this request runs (its ``plugin_key``) and the load it runs in: bound per incoming
# request, so it follows that code onto the host loop's tasks; a thread the plugin starts itself has none.
_EXECUTING_PLUGIN: contextvars.ContextVar[tuple[str, Optional[int]]] = contextvars.ContextVar(
    "plugin_host_executing", default=("", None))


class RemoteRegistration:
    """Child-side twin of ``PluginRegistration``: ``dispose()`` releases the Hermes-side entry."""

    def __init__(self, runtime: HostRuntime, handle_id: int, kind: str, key: str):
        self._runtime, self._id, self.kind, self.key = runtime, handle_id, kind, key
        self._disposed = False

    @property
    def active(self) -> bool:
        return not self._disposed

    def dispose(self) -> None:
        if self._disposed:
            return
        self._disposed = True
        self._runtime.channel.call("dispose", {"handle": self._id})


class RemoteFacade:
    """``ctx.state`` / ``ctx.llm`` / ...: every method call runs on the Hermes-side facade."""

    def __init__(self, runtime: HostRuntime, ctx: RemotePluginContext, name: str):
        self._runtime, self._ctx, self._name = runtime, ctx, name
        self._methods: dict[str, bool] = {}  # method name -> is a coroutine function in Hermes

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("_"):
            raise AttributeError(attr)
        if attr not in self._methods:
            value = self._runtime.facade_call(self._ctx, self._name, attr, _probe=True)
            if not (isinstance(value, dict) and value.get("__method__")):
                return value  # a plain attribute (``ctx.state.data_dir``): read fresh every time
            self._methods[attr] = bool(value.get("async"))
        call = functools.partial(self._runtime.facade_call, self._ctx, self._name, attr)
        if not self._methods[attr]:
            return call

        async def remote(*args: Any, **kwargs: Any) -> Any:  # ``await ctx.llm.acomplete(...)``
            return await asyncio.to_thread(call, *args, **kwargs)

        remote.__name__ = attr
        return remote


class RemotePluginContext:
    """What ``register(ctx)`` receives inside the host. Mirrors ``PluginContext``'s public surface as
    announced by Hermes at load, so ``hasattr(ctx, "register_x")`` answers the same as in-process."""

    def __init__(self, runtime: HostRuntime, plugin_key: str, info: dict[str, Any]):
        self._runtime, self._plugin_key = runtime, plugin_key
        self._load = info.get("load")
        self._methods = set(info.get("ctx_methods") or ())
        self._facades: dict[str, RemoteFacade] = {}
        self.manifest = types.SimpleNamespace(**(info.get("manifest") or {}))
        self.plugin_id = info.get("plugin_id") or plugin_key
        self.profile_name = info.get("profile_name")
        self._active = True
        self._cleaning = False
        self._deadline = info.get("deadline")

    def _check_active(self, *, cleanup: bool = False) -> None:
        if cleanup and self._cleaning and _CLEANUP_CONTEXT.get() is self:
            return
        if not self._active:
            raise RuntimeError(f"Plugin '{self.plugin_id}' has been unloaded")
        if self._deadline is not None and time.monotonic() >= self._deadline:
            raise RuntimeError(f"Plugin '{self.plugin_id}' load timed out")

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        from hermes_cli.plugin_isolation import (
            HOST_REMOTE_FACADES, HOST_SKIPPED_CTX_METHODS, HOST_UNSUPPORTED_CTX_METHODS,
        )
        if name in HOST_UNSUPPORTED_CTX_METHODS:
            def unsupported(*_args: Any, **_kwargs: Any) -> Any:
                raise PluginHostUnsupported(
                    f"ctx.{name}() cannot run in the plugin host: {HOST_UNSUPPORTED_CTX_METHODS[name]}; "
                    "the plugin loads only with plugins.isolation: in_process")
            return unsupported
        if name in HOST_SKIPPED_CTX_METHODS:
            def skipped(*_args: Any, **_kwargs: Any) -> None:
                logger.warning("Plugin '%s': ctx.%s() is skipped in the plugin host (%s)",
                               self.manifest.name, name, HOST_SKIPPED_CTX_METHODS[name])
            return skipped
        if name in HOST_REMOTE_FACADES:
            return self._facades.setdefault(name, RemoteFacade(self._runtime, self, name))
        if name not in self._methods:
            raise AttributeError(f"'PluginContext' object has no attribute {name!r}")
        return functools.partial(self._runtime.ctx_call, self, name)

    def on_unload(self, callback: Callable[[], Any]) -> PluginRegistration:
        from hermes_cli.plugins_ledger import PluginRegistration
        if not callable(callback):
            raise TypeError("on_unload() callback must be callable")
        with self._runtime._lock:
            self._check_active()
            handle = PluginRegistration("on_unload", getattr(callback, "__name__", "callback"), callback,
                                        plugin_key=self._plugin_key)

        @functools.wraps(callback)
        def release():
            with self._runtime._lock:
                if not handle.active:
                    return None
                handle._disposed = True
            return handle.release()

        # Keep dispose() local (including calls from the host loop), but let the parent's
        # ordinary ledger choose when this callback runs among its other registrations.
        self._runtime.ctx_call(self, "on_unload", release)
        return handle

    def current_cron_execution(self) -> CronExecution | None:
        from cron.execution_identity import CronExecution
        return restore(self._runtime.ctx_call(self, "current_cron_execution"), CronExecution)

    def inventory(self) -> PluginInventory:
        from hermes_cli.plugin_events import PluginInventory
        value = self._runtime.ctx_call(self, "inventory")
        if value is None:
            raise RuntimeError("The plugin is no longer loaded")
        return restore(value, PluginInventory)

    def register_subagent_observer(self, callback: Callable[[SubagentEvent], None]) -> None:
        from hermes_cli.plugin_events import SubagentEvent

        def receive(event: object) -> None:
            callback(restore(event, SubagentEvent))

        self._runtime.ctx_call(self, "register_subagent_observer", receive)

    def cron_delivery_platforms(self, job_id: Optional[str] = None) -> Optional[tuple[str, ...]]:
        result = self._runtime.ctx_call(self, "cron_delivery_platforms", job_id)
        return None if result is None else tuple(result)

    def webhook_delivery_platforms(self) -> Optional[tuple[str, ...]]:
        result = self._runtime.ctx_call(self, "webhook_delivery_platforms")
        return None if result is None else tuple(result)

    def spawn_task(self, coro: Any, *, name: Optional[str] = None) -> Any:
        return self._runtime.spawn(self, coro, name=name)


@dataclass
class _ApiRevision:
    revision: str
    app: Any
    modules: dict
    lifespan: Any = None
    requests: int = 0
    drained: threading.Condition = field(default_factory=threading.Condition)


@dataclass
class _ApiCache:
    # A validation can finish after its caller timed out. Only a request promotes it.
    lock: threading.Lock = field(default_factory=threading.Lock)
    active: Optional[_ApiRevision] = None
    previous: Optional[_ApiRevision] = None
    candidate: Optional[_ApiRevision] = None


def _take_api_modules(params: dict) -> dict:
    from hermes_cli.web_server_plugin_remount import api_module_names
    names = api_module_names(str(params["plugin"]), params["dashboard_dir"])
    return {name: sys.modules.pop(name) for name in names if name in sys.modules}


class HostRuntime:
    """Reference tables, the asyncio loop for async plugin code, and the request handler."""

    def __init__(self, reader, writer):
        self.refs: dict[int, Any] = {}
        self.owners: dict[int, str] = {}
        self._ids = itertools.count(1)
        self._lock = threading.RLock()
        # Category collectors have no parent cleanup ledger; general plugins enrol there instead.
        self.unload_callbacks: dict[str, list[PluginRegistration]] = {}
        self.background_tasks: dict[str, set] = {}
        self.modules: dict[str, str] = {}
        self.plugin_paths: dict[str, Path] = {}
        self.contexts: dict[str, RemotePluginContext] = {}
        self.loading: set[str] = set()
        self.asgi_apps: dict[str, _ApiCache] = {}
        from providers import _HOST_IMPORT_LOCK
        # Discovery inside a plugin import must join the same reentrant capture lock.
        self._import_lock = _HOST_IMPORT_LOCK
        self.imported_modules: dict[Path, types.ModuleType] = {}
        self.loads: dict[str, int] = {}
        self.stopped = threading.Event()
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self.loop.run_forever, name="plugin-host-loop", daemon=True).start()
        self.channel = Channel(reader, writer, self.handle, name="plugin-host",
                               on_close=lambda _reason: self.stopped.set(),
                               context_for_origin=self._context_for_origin)

    # -- references -----------------------------------------------------------------------------
    def _remember(self, plugin_key: str, value: Any) -> int:
        with self._lock:
            ref = next(self._ids)
            self.refs[ref] = value
            self.owners[ref] = plugin_key
        return ref

    def ref_for(self, plugin_key: str, value: Any, *, allow_objects: bool) -> Optional[dict]:
        if isinstance(value, type):
            return None
        if callable(value) and not (allow_objects and _is_provider_object(value)):
            return {"__callable__": self._remember(plugin_key, value), "async": is_async_callable(value),
                    "sig": describe_signature(value), "name": getattr(value, "__name__", "callback"),
                    "qualname": getattr(value, "__qualname__", None),
                    "module": getattr(value, "__module__", None)}
        if allow_objects and _is_provider_object(value):
            return self._describe_object(plugin_key, value)
        return None

    def _describe_object(self, plugin_key: str, obj: Any) -> dict:
        """Method table + attribute plan for a provider object; every method runs here, in the host."""
        methods: dict[str, Any] = {}
        instance = sorted(k for k in vars(obj) if not k.startswith("_")) if hasattr(obj, "__dict__") else []
        live: list[str] = list(instance)
        for name in dir(obj):
            if name.startswith("_") or name in instance:
                continue
            raw = _plugin_member(obj, name)
            if isinstance(raw, property) or type(raw).__name__ == "cached_property":
                live.append(name)
                continue
            value = getattr(obj, name, None)
            if callable(value):
                methods[name] = {"async": is_async_callable(value), "sig": describe_signature(value)}
            else:
                # Class-level defaults too: an engine that sets ``context_length`` only later in
                # ``update_model()`` must not read as the base-class default forever in Hermes.
                live.append(name)
        return {"__object__": self._remember(plugin_key, obj), "methods": methods, "live": live,
                "type": type(obj).__name__}

    def resolve_from_parent(self, ref: dict) -> Any:
        if "__handle__" in ref:
            return RemoteRegistration(self, int(ref["__handle__"]), str(ref.get("kind") or ""),
                                      str(ref.get("key") or ""))
        return Opaque("callable" if "__callable__" in ref else "object")

    # -- outgoing ---------------------------------------------------------------------------------
    def _send_call(self, method: str, ctx: RemotePluginContext, payload: dict[str, Any], *, allow_objects: bool) -> Any:
        # Check and encode together so unload cannot sweep refs and then have a late call add more.
        with self._lock:
            ctx._check_active(cleanup=True)
            refs = functools.partial(self.ref_for, ctx._plugin_key, allow_objects=allow_objects)
            payload = {**payload, "plugin": ctx._plugin_key, "load": ctx._load,
                       "args": encode(list(payload.pop("args", ())), refs),
                       "kwargs": encode(dict(payload.pop("kwargs", {})), refs)}
        return decode(self.channel.call(method, payload), self.resolve_from_parent)

    def ctx_call(self, ctx: RemotePluginContext, method: str, /, *args: Any, **kwargs: Any) -> Any:
        from hermes_cli.plugin_isolation import HOST_OBJECT_BASES
        return self._send_call("ctx", ctx, {"method": method, "args": args, "kwargs": kwargs},
                               allow_objects=method in HOST_OBJECT_BASES)

    def facade_call(self, ctx: RemotePluginContext, facade: str, method: str, *args: Any, _probe: bool = False,
                    **kwargs: Any) -> Any:
        payload = {"facade": facade, "method": method, "probe": _probe, "args": args, "kwargs": kwargs}
        if facade != "media" or _probe:
            return self._send_call("facade", ctx, payload, allow_objects=False)
        from hermes_cli.plugin_media import PluginMedia

        refs: list[int] = []

        def receiver(value: object) -> dict[str, object] | None:
            if not callable(value):
                return None
            if is_async_callable(value):
                raise TypeError("Expected a synchronous receiver")
            refs.append(self._remember(ctx._plugin_key, value))
            return {"__callable__": refs[-1]}

        try:
            with self._lock:
                ctx._check_active(cleanup=True)
                payload.update(plugin=ctx._plugin_key, load=ctx._load, args=encode(list(args), receiver),
                               kwargs=encode(kwargs, receiver))
            result = self.channel.call("facade", payload)
            return restore(decode(result, self.resolve_from_parent), declared_return(PluginMedia, method))
        finally:
            with self._lock:
                for ref in refs:
                    self.refs.pop(ref, None)
                    self.owners.pop(ref, None)

    def session_event(self, plugin_id: str, session_id: str, event: str, payload: dict) -> Any:
        """``emit_plugin_session_event`` in the gateway process, which holds the sessions, sent as the
        plugin whose code is running (``plugin``). ``payload`` is already plain JSON, so it travels as
        is (no ``encode``: its keys are the plugin's own)."""
        plugin, load = _EXECUTING_PLUGIN.get()
        return self.channel.call("session_event", {"plugin": plugin, "load": load, "plugin_id": plugin_id,
                                                   "session_id": session_id, "event": event, "payload": payload})

    def spawn(self, ctx: RemotePluginContext, coro: Any, *, name: Optional[str] = None) -> Any:
        if not inspect.iscoroutine(coro):
            raise TypeError("spawn_task() requires a coroutine object")
        plugin_key = ctx._plugin_key
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        with self._lock:
            try:
                ctx._check_active()
            except RuntimeError:
                coro.close()
                raise
            owned = _on_behalf_of(coro, serving_request())
            future = self.loop.create_task(owned, name=name or f"plugin:{ctx.plugin_id}:task") \
                if loop is self.loop else asyncio.run_coroutine_threadsafe(owned, self.loop)
            self.background_tasks.setdefault(plugin_key, set()).add(future)
        def forget(done):
            with self._lock:
                tasks = self.background_tasks.get(plugin_key)
                if tasks is not None:
                    tasks.discard(done)
                    if not tasks:
                        self.background_tasks.pop(plugin_key, None)
        future.add_done_callback(forget)
        return asyncio.wrap_future(future, loop=loop) if loop is not None and loop is not self.loop else future

    # -- incoming ---------------------------------------------------------------------------------
    def _context_for_origin(self, origin: Optional[int]) -> contextvars.Context:
        # A nested parent->child call inherits only its still-pending child's provenance.
        caller = self.channel.context_of(origin)
        return caller.copy() if caller is not None else contextvars.Context()

    def handle(self, method: str, params: dict[str, Any], _origin: Optional[int]) -> Any:
        handler = _HANDLERS.get(method)
        if handler is None:
            raise ValueError(f"unknown plugin host request {method!r}")
        ref = params.get("ref")
        plugin = str(params.get("plugin_key") or "") if ref is None else self.owners.get(int(ref), "")
        token = _EXECUTING_PLUGIN.set((plugin, params["load"] if "load" in params else self.loads.get(plugin)))
        try:
            return handler(self, params)
        finally:
            _EXECUTING_PLUGIN.reset(token)

    def _run(self, result: Any) -> Any:
        """Await plugin coroutines on the host loop, still attributed to the request being served
        (their ``ctx`` calls then run in that caller's session, not a bare context)."""
        if inspect.isawaitable(result):
            return asyncio.run_coroutine_threadsafe(_on_behalf_of(result, serving_request()), self.loop).result()
        return result

    def _encode_result(self, plugin_key: str, value: Any) -> Any:
        def refs(obj: Any) -> Optional[dict]:
            if _provider_base(obj) is not None:  # e.g. the engine ``clone_for_agent`` returns
                return self._describe_object(plugin_key, obj)
            return self.ref_for(plugin_key, obj, allow_objects=False)

        return encode(value, refs)

    def _decode_args(self, params: dict[str, Any]):
        return decode(params.get("args") or [], self._resolve_host_ref), \
            decode(params.get("kwargs") or {}, self._resolve_host_ref)

    def _resolve_host_ref(self, ref: dict) -> Any:
        if "__callable__" in ref:
            return self._host_callable_proxy(ref)
        return self.resolve_from_parent(ref)

    def _host_callable_proxy(self, ref: dict) -> Callable[..., Any]:
        """A host-side callable that arrived inside a call's arguments (``notice_callback``): calling
        it sends ``host_invoke`` back to the parent. A ref the parent has since released (the next
        turn's callback replaced it) no-ops, the same as a notice sink that is gone."""
        ref_id, async_ref = int(ref["__callable__"]), bool(ref.get("async"))

        def invoke(*args: Any, **kwargs: Any) -> Any:
            try:
                return decode(self.channel.call("host_invoke", {"ref": ref_id,
                                                                "args": encode(list(args)),
                                                                "kwargs": encode(dict(kwargs))}), None)
            except HostCallableReleased:
                logger.debug("plugin host callable %s was released; dropping the call", ref.get("name"))
                return None

        if not async_ref:
            return invoke

        async def async_invoke(*args: Any, **kwargs: Any) -> Any:
            return await asyncio.to_thread(invoke, *args, **kwargs)

        return async_invoke

    def op_hello(self, _params: dict[str, Any]) -> dict[str, Any]:
        return {"protocol": PROTOCOL_VERSION, "pid": os.getpid(), "python": sys.version.split()[0]}

    def _import_directory(self, params: dict[str, Any]) -> types.ModuleType:
        """Called under _import_lock: general/category names share one source's import epoch."""
        plugin_dir = Path(str(params["path"])).resolve()
        module = self.imported_modules.get(plugin_dir)
        if module is None:
            module = self.imported_modules[plugin_dir] = _import_plugin(params)
        self.plugin_paths[str(params["plugin_key"])] = plugin_dir
        self.modules[str(params["plugin_key"])] = module.__name__
        return module

    def op_load(self, params: dict[str, Any]) -> dict[str, Any]:
        plugin_key = str(params["plugin_key"])
        ctx = RemotePluginContext(self, plugin_key, params)
        with self._lock:
            # A deadline's unload RPC can overtake this request's worker. Do not resurrect it.
            ctx._check_active()
            self.loads[plugin_key] = params["load"]
            self.contexts[plugin_key] = ctx
            self.loading.add(plugin_key)
        try:
            with self._import_lock:
                target = _import_plugin(params) if params.get("entrypoint") else self._import_directory(params)
            register = target if callable(target) and not isinstance(target, types.ModuleType) \
                else getattr(target, "register", None)
            module_name = getattr(target, "__name__", None) or getattr(register, "__module__", None)
            if params.get("entrypoint"):
                self.modules[plugin_key] = str(module_name or "")
            ctx._check_active()
            if not callable(register):
                raise AttributeError(f"Plugin '{params.get('name')}' has no register() function")
            result = register(ctx)
            if inspect.iscoroutine(result):
                self.spawn(ctx, result).result()
            else:
                self._run(result)
            with self._lock:
                ctx._check_active()
                ctx._deadline = None
            return {"module": module_name}
        finally:
            with self._lock:
                self.loading.discard(plugin_key)
                unloaded = self.contexts.get(plugin_key) is not ctx
            if unloaded:
                self.op_unload(params)  # finish module eviction deferred while import/register ran

    def op_load_instance(self, params: dict[str, Any]) -> Any:
        """Category plugins (memory provider, context engine, cron scheduler): import the directory,
        run ``register(ctx)`` capturing the one ``capture`` registration, else instantiate the first
        subclass of ``base``. Other registrations reach Hermes only when it bound a ctx for them."""
        plugin_key = str(params["plugin_key"])
        # Hermes asks for a fresh instance many times (agent cache, doctor, dashboard); like the
        # in-process loader, the module body runs once per host and only the instance is new.
        with self._import_lock:
            module = self._import_directory(params)
            self.loads[plugin_key] = params["load"]
        base = _import_base(str(params["base"]))
        capture = str(params["capture"])
        captured: list[Any] = []
        register = getattr(module, "register", None)
        if callable(register):
            ctx = _CapturingContext(self, plugin_key, params, capture, base, captured,
                                    forward=bool(params.get("forward")))
            with self._lock:
                self.contexts[plugin_key] = ctx
            try:
                self._run(register(ctx))
            except Exception as exc:
                if not captured:
                    logger.debug("register() failed for %s: %s", params.get("name"), exc)
        if not captured:
            for attr in dir(module):
                value = getattr(module, attr, None)
                if isinstance(value, type) and issubclass(value, base) and value is not base:
                    try:
                        captured.append(value())
                        break
                    except Exception:
                        continue
        if not captured:
            return None
        return self._describe_object(plugin_key, captured[0])

    def op_profile_call(self, params: dict[str, Any]) -> Any:
        """Run one overridden method (or callable field) of a model-provider profile, loading the
        plugin on first use in this host process. Addressed by name, so it survives host restarts."""
        profiles = capture_profiles(str(params["path"]), str(params["module_name"]),
                                    fingerprint=str(params["fingerprint"]))
        profile = {p.name: p for p in profiles}[str(params["profile"])]
        if reason := _host_unsupported_reason(profile):
            raise PluginHostUnsupported(f"provider profile {profile.name!r} runs only in-process: {reason}")
        from providers.base import ProviderProfile
        attr = str(params["attr"])
        member = _plugin_member(profile, attr, base=ProviderProfile)
        if attr.startswith("_") or member is _NO_MEMBER or member is None or isinstance(member, property):
            raise PluginHostUnsupported(f"{profile.name}.{attr} is not a hosted override")
        target = getattr(profile, attr)
        args, kwargs = self._decode_args(params)
        return encode(self._run(target(*args, **kwargs)))

    def _api_cache(self, params: dict) -> _ApiCache:
        key = str(Path(params["dashboard_dir"]) / params["api_file"])
        return self.asgi_apps.get(key) or self.asgi_apps.setdefault(key, _ApiCache())

    def _asgi_app(self, params: dict[str, Any], *, strict: bool = False) -> Any:
        cache = self._api_cache(params)
        with cache.lock:
            return self._api_revision(cache, params, strict=strict).app

    def _api_revision(self, cache: _ApiCache, params: dict, *, strict: bool = False) -> _ApiRevision:
        """Only a request promotes a validated update. Delayed requests can still use the previous app."""
        revision = str(params.get("revision") or "")
        active = cache.active
        if active and (not revision or revision == active.revision):
            return active
        candidate = cache.candidate
        if not candidate or candidate.revision != revision:
            if not strict and cache.previous and cache.previous.revision == revision:
                return cache.previous
            try:
                candidate = self._stage_asgi_app(params, revision)
            except Exception:
                if not active or strict:
                    raise
                logger.warning("Updated dashboard api %s failed to load; keeping previous app", params["plugin"], exc_info=True)
                return active
        if strict:
            cache.candidate = candidate
        else:
            self._close_asgi_app(cache.previous)
            self._close_asgi_app(active)
            _take_api_modules(params)
            sys.modules.update(candidate.modules)
            cache.previous, cache.active, cache.candidate = active, candidate, None
        return candidate

    def _stage_asgi_app(self, params: dict, revision: str) -> _ApiRevision:
        """Keep candidate modules off the active import path until promotion."""
        previous = _take_api_modules(params)
        try:
            app = self._import_asgi_app(params)
        finally:
            modules = _take_api_modules(params)
            sys.modules.update(previous)
        return _ApiRevision(revision, app, modules)

    def _import_asgi_app(self, params: dict[str, Any]) -> Any:
        """Import the API file afresh and wrap its router."""
        from fastapi import FastAPI
        api_path = Path(str(params["dashboard_dir"])) / str(params["api_file"])
        module_name = f"hermes_dashboard_plugin_{params['plugin']}"
        spec = importlib.util.spec_from_file_location(module_name, api_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load dashboard api {api_path}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        exec(compile(api_path.read_bytes(), str(api_path), "exec", dont_inherit=True), module.__dict__)
        from hermes_cli.plugin_events import dashboard_router
        router = dashboard_router(module, str(params["plugin"]))
        app = FastAPI()
        app.include_router(router)
        return app

    def op_asgi_load(self, params: dict[str, Any]) -> Any:
        """Load the plugin's dashboard API at ``revision`` now, raising when it does not import: the
        dashboard asks before it reports an update as live. A failure leaves the loaded app serving."""
        self._asgi_app(params, strict=True)
        return encode(True)

    def op_asgi(self, params: dict[str, Any]) -> Any:
        """Serve one dashboard API request with the plugin's FastAPI ``router``."""
        cache = self._api_cache(params)
        with cache.lock:
            if not params.get("revision"):  # A direct host call has no dashboard mount tracking its revision.
                path = Path(params["dashboard_dir"]) / params["api_file"]
                params["revision"] = hashlib.sha256(path.read_bytes()).hexdigest()
            entry = self._api_revision(cache, params)
            app = entry.app
            if entry.lifespan is None:
                lifespan = app.router.lifespan_context(app)
                self._run(lifespan.__aenter__())
                entry.lifespan = lifespan
            with entry.drained:
                entry.requests += 1

        async def request() -> dict[str, Any]:
            import httpx
            from hermes_cli.plugin_host_http_auth import with_hosted_admission
            transport = httpx.ASGITransport(app=with_hosted_admission(app, params.get("authenticated")),
                                            root_path=str(params["root_path"]))
            async with httpx.AsyncClient(transport=transport) as client:
                async with client.stream(
                    str(params["method"]), str(params["url"]),
                    headers=[tuple(h) for h in params.get("headers") or []],
                    content=decode(params.get("body")) or b"") as response:
                    # Keep the encoded representation paired with its Content-Encoding header.
                    body = b"".join([chunk async for chunk in response.aiter_raw()])
                    return {"status": response.status_code, "headers": list(response.headers.multi_items()),
                            "body": body}

        try:
            return encode(self._run(request()))
        finally:
            with entry.drained:
                entry.requests -= 1
                entry.drained.notify_all()

    def _close_asgi_app(self, entry: Optional[_ApiRevision]) -> None:
        # Only this API's admissions are paused; siblings and in-flight requests can still finish.
        if entry is None or entry.lifespan is None:
            return
        with entry.drained:
            entry.drained.wait_for(lambda: not entry.requests)
        try:
            self._run(entry.lifespan.__aexit__(None, None, None))
        except Exception:
            logger.warning("Dashboard shutdown failed", exc_info=True)
        finally:
            entry.lifespan = None

    def _close_asgi_apps(self, plugin_dir: Optional[Path] = None) -> None:
        for path, cache in list(self.asgi_apps.items()):
            if plugin_dir is not None and not Path(path).resolve().is_relative_to(plugin_dir):
                continue
            with cache.lock:
                self._close_asgi_app(cache.previous)
                self._close_asgi_app(cache.active)
                if cache.active:
                    for name, module in cache.active.modules.items():
                        if sys.modules.get(name) is module:
                            sys.modules.pop(name)
                cache.active = cache.previous = cache.candidate = None

    def op_invoke(self, params: dict[str, Any]) -> Any:
        ref = int(params["ref"])
        with self._lock:
            fn = self.refs.get(ref)
            if fn is None:
                raise LookupError(f"plugin host callable {ref} was released")
            plugin_key = self.owners.get(ref, "")
            ctx = self.contexts.get(plugin_key) if params.get("cleanup") else None
            if ctx is not None:
                ctx._active = False
                ctx._cleaning = True
        token = _CLEANUP_CONTEXT.set(ctx) if ctx is not None else None
        try:
            args, kwargs = self._decode_args(params)
            result = self._run(fn(*args, **kwargs))
            return None if params.get("cleanup") else self._encode_result(plugin_key, result)
        finally:
            if token is not None:
                _CLEANUP_CONTEXT.reset(token)
            if ctx is not None:
                ctx._cleaning = False

    def op_obj_invoke(self, params: dict[str, Any]) -> Any:
        ref = int(params["ref"])
        obj = self.refs.get(ref)
        if obj is None:
            raise LookupError(f"plugin host object {ref} was released")
        method = str(params["method"])
        if method.startswith("_"):
            raise AttributeError(method)
        args, kwargs = self._decode_args(params)
        base = _provider_base(obj)
        if base is not None:  # the ABC's annotations say what Hermes passed (``home_path: Path``)
            args, kwargs = restore_arguments(declared_member(base, method), args, kwargs)
        return self._encode_result(self.owners.get(ref, ""), self._run(getattr(obj, method)(*args, **kwargs)))

    def op_obj_getattr(self, params: dict[str, Any]) -> Any:
        obj = self.refs.get(int(params["ref"]))
        name = str(params["name"])
        if obj is None:
            raise LookupError(f"plugin host object {params['ref']} was released")
        if name.startswith("_") or not hasattr(obj, name):
            return {"__missing__": name}
        return self._encode_result(self.owners.get(int(params["ref"]), ""), getattr(obj, name))

    def op_release(self, params: dict[str, Any]) -> None:
        """Drop objects whose Hermes-side proxies were garbage-collected."""
        with self._lock:
            for ref in params.get("refs") or ():
                self.refs.pop(int(ref), None)
                self.owners.pop(int(ref), None)

    def op_config_schema(self, params: dict[str, Any]) -> Any:
        """A memory provider's ``config_schema.py`` ``CONFIG_SCHEMA`` (user code: it runs here)."""
        path = Path(str(params["path"]))
        spec = importlib.util.spec_from_file_location(f"_hermes_memory_config_schema.{path.parent.name}", path)
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load {path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return encode(getattr(module, "CONFIG_SCHEMA", None))

    def op_obj_setattr(self, params: dict[str, Any]) -> None:
        obj = self.refs.get(int(params["ref"]))
        name = str(params["name"])
        if obj is None or name.startswith("_"):
            raise AttributeError(name)
        setattr(obj, name, decode(params.get("value"), None))

    def op_unload(self, params: dict[str, Any]) -> dict[str, Any]:
        plugin_key = str(params["plugin_key"])
        errors = []
        with self._lock:
            ctx = self.contexts.pop(plugin_key, None)
            if ctx is not None:
                ctx._active = False
            loading = plugin_key in self.loading
            tasks = self.background_tasks.pop(plugin_key, ())
            callbacks = self.unload_callbacks.pop(plugin_key, [])
            if ctx is not None:
                ctx._cleaning = True
        token = _CLEANUP_CONTEXT.set(ctx)
        try:
            for handle in reversed(callbacks):
                if not handle.active:
                    continue
                handle._disposed = True
                try:
                    self._run(handle.release())
                except Exception as exc:
                    errors.append(f"{type(exc).__name__}: {exc}")
        finally:
            _CLEANUP_CONTEXT.reset(token)
            if ctx is not None:
                ctx._cleaning = False
        for task in tasks:
            self.loop.call_soon_threadsafe(task.cancel)
        with self._lock:
            for ref in [r for r, owner in self.owners.items() if owner == plugin_key]:
                self.refs.pop(ref, None)
                self.owners.pop(ref, None)
            self.loads.pop(plugin_key, None)
        if loading:
            return {"errors": errors}  # never wait on a stalled import; op_load finishes eviction
        with self._import_lock:
            plugin_dir = self.plugin_paths.pop(plugin_key, None)
            module_name = self.modules.pop(plugin_key, "")
            if plugin_dir is not None:
                self.imported_modules.pop(plugin_dir, None)
                # Other category/general keys described the same retired module, not a future reload.
                for owner, path in list(self.plugin_paths.items()):
                    if path == plugin_dir:
                        self.plugin_paths.pop(owner)
                        self.modules.pop(owner, None)
            if module_name:
                _evict_module_tree(module_name)
        if plugin_dir is not None:
            self._close_asgi_apps(plugin_dir)
        return {"errors": errors}

    def op_shutdown(self, _params: dict[str, Any]) -> None:
        for plugin_key in set(self.contexts) | set(self.unload_callbacks) | set(self.background_tasks):
            self.op_unload({"plugin_key": plugin_key})
        self._close_asgi_apps()
        self.stopped.set()


_HANDLERS: dict[str, Callable[[HostRuntime, dict[str, Any]], Any]] = {
    "hello": HostRuntime.op_hello, "load": HostRuntime.op_load, "load_instance": HostRuntime.op_load_instance,
    "asgi": HostRuntime.op_asgi, "asgi_load": HostRuntime.op_asgi_load, "profile_call": HostRuntime.op_profile_call,
    "invoke": HostRuntime.op_invoke,
    "obj_invoke": HostRuntime.op_obj_invoke, "obj_getattr": HostRuntime.op_obj_getattr,
    "obj_setattr": HostRuntime.op_obj_setattr, "unload": HostRuntime.op_unload,
    "release": HostRuntime.op_release, "config_schema": HostRuntime.op_config_schema,
    "shutdown": HostRuntime.op_shutdown,
}


class _CapturingContext(RemotePluginContext):
    """``register(ctx)`` for a category plugin: the category's own registration is kept here; the rest
    forward to Hermes when it bound a context (memory providers), else are no-ops."""

    def __init__(self, runtime: HostRuntime, plugin_key: str, info: dict[str, Any], capture: str,
                 base: type, captured: list[Any], *, forward: bool):
        super().__init__(runtime, plugin_key, info)
        self._capture, self._base, self._captured, self._forward = capture, base, captured, forward

    def on_unload(self, callback: Callable[[], Any]) -> PluginRegistration:
        from hermes_cli.plugins_ledger import PluginRegistration
        if not callable(callback):
            raise TypeError("on_unload() callback must be callable")
        with self._runtime._lock:
            self._check_active()
            handle = PluginRegistration("on_unload", getattr(callback, "__name__", "callback"), callback,
                                        plugin_key=self._plugin_key)
            self._runtime.unload_callbacks.setdefault(self._plugin_key, []).append(handle)
            return handle

    def __getattr__(self, name: str) -> Any:
        if name == self._capture:
            def capture(obj: Any, *_args: Any, **_kwargs: Any) -> None:
                if isinstance(obj, self._base) and not self._captured:
                    self._captured.append(obj)
            return capture
        if not self._forward and (name.startswith("register_") or name in {"subscribe"}):
            return lambda *_args, **_kwargs: None
        return super().__getattr__(name)


def _import_base(ref: str) -> type:
    module, attr = ref.split(":")
    return getattr(importlib.import_module(module), attr)


def _provider_base(value: Any) -> Optional[type]:
    """The provider ABC (``HOST_OBJECT_BASES``) ``value`` implements. Only an already-imported base
    can match: a plugin object subclassing it imported it."""
    from hermes_agent.compat.finder import current_name
    from hermes_agent.compat.moves import MOVES
    from hermes_cli.plugin_isolation import HOST_OBJECT_BASES
    for ref in HOST_OBJECT_BASES.values():
        module, attr = ref.split(":")
        for name in (module, current_name(module, MOVES)):
            base = getattr(sys.modules.get(name), attr, None)
            if isinstance(base, type) and isinstance(value, base):
                return base
    return None


def _is_provider_object(value: Any) -> bool:
    """A plugin-defined instance (provider/engine), as opposed to a function or bound method."""
    return not isinstance(value, (types.FunctionType, types.MethodType, types.BuiltinFunctionType,
                                  functools.partial, type)) and type(value).__module__ != "builtins"


async def _on_behalf_of(awaitable: Any, origin: Optional[int]) -> Any:
    bind_serving_request(origin)  # this task's context only; tasks it spawns inherit it
    return await awaitable


def _evict_module_tree(module_name: str) -> None:
    """Drop ``module_name`` and its ``module_name.*`` submodules from ``sys.modules``.

    Plugin async code (the ``plugin-host-loop`` thread) and plugin-started threads import while this
    runs, so the ``list()`` snapshot is load-bearing: iterating the live mapping raises ``RuntimeError:
    dictionary changed size during iteration`` (the race ``plugins_loader._evict_modules`` was fixed for).
    """
    prefix = f"{module_name}."
    for name in list(sys.modules):  # snapshot first — never iterate the live mapping
        if name == module_name or name.startswith(prefix):
            sys.modules.pop(name, None)


class _PluginSourceLoader(importlib.machinery.SourceFileLoader):
    """Plugin generations are content-addressed; timestamp-validated bytecode is insufficient."""

    def get_code(self, fullname):
        path = self.get_filename(fullname)
        return self.source_to_code(self.get_data(path), path)


class _PluginSourceFinder:
    def __init__(self):
        self.namespaces: tuple[str, ...] = ()

    def find_spec(self, fullname, path=None, target=None):
        if not any(fullname.startswith(name + ".") for name in self.namespaces):
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path, target)
        if spec is not None and isinstance(spec.loader, importlib.machinery.SourceFileLoader):
            spec.loader = _PluginSourceLoader(fullname, spec.loader.path)
            return spec
        return None


_PLUGIN_SOURCE_FINDER = _PluginSourceFinder()


def _import_plugin(params: dict[str, Any]) -> Any:
    """Import a directory plugin under the module name Hermes assigned, or resolve an entry point."""
    if params.get("entrypoint"):
        for ep in importlib.metadata.entry_points().select(group=_ENTRY_POINTS_GROUP):
            if ep.name == params.get("name"):
                return ep.load()
        raise ImportError(f"Entry point '{params.get('name')}' not found in group '{_ENTRY_POINTS_GROUP}'")
    plugin_dir = Path(str(params["path"]))
    init_file = plugin_dir / "__init__.py"
    if not init_file.exists():
        raise FileNotFoundError(f"No __init__.py in {plugin_dir}")
    module_name = str(params["module_name"])
    # Keep the namespace-scoped finder for helpers first imported later by a callback.
    if module_name not in _PLUGIN_SOURCE_FINDER.namespaces:
        # Readers include concurrent callbacks doing deferred imports.
        _PLUGIN_SOURCE_FINDER.namespaces += (module_name,)
    if _PLUGIN_SOURCE_FINDER not in sys.meta_path:
        sys.meta_path.insert(0, _PLUGIN_SOURCE_FINDER)
    # A re-import rebuilds the root below, so drop any previous incarnation's submodules with it;
    # otherwise `from .provider import X` resolves against the stale module object in sys.modules.
    # Callers serialize this with _import_lock (the one-shot extraction process is cold anyway).
    _evict_module_tree(module_name)
    parts = module_name.split(".")[:-1]
    for i in range(1, len(parts) + 1):  # synthetic parent packages (hermes_plugins, _hermes_user_memory)
        parent = ".".join(parts[:i])
        if parent not in sys.modules:
            ns_pkg = types.ModuleType(parent)
            ns_pkg.__path__ = []  # type: ignore[attr-defined]
            ns_pkg.__package__ = parent
            sys.modules[parent] = ns_pkg
    spec = importlib.util.spec_from_file_location(
        module_name, init_file, loader=_PluginSourceLoader(module_name, str(init_file)),
        submodule_search_locations=[str(plugin_dir)])
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot create module spec for {init_file}")
    module = importlib.util.module_from_spec(spec)
    module.__package__ = module_name
    module.__path__ = [str(plugin_dir)]  # type: ignore[attr-defined]
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        _evict_module_tree(module_name)
        raise
    return module


def _take_protocol_streams():
    """Duplicate stdin/stdout for the channel, then point fd 0 at /dev/null and fd 1 at stderr."""
    reader = os.fdopen(os.dup(0), "rb")  # windows-footgun: ok — binary protocol stream
    writer = os.fdopen(os.dup(1), "wb")  # windows-footgun: ok — binary protocol stream
    devnull = os.open(os.devnull, os.O_RDONLY)
    os.dup2(devnull, 0)
    os.close(devnull)
    os.dup2(2, 1)
    sys.stdin = open(os.devnull, encoding="utf-8-sig")
    sys.stdout = sys.stderr
    return reader, writer


def capture_profiles(path: str, module_name: str, *, fingerprint: Optional[str] = None) -> list[Any]:
    """Return this source generation's profiles, reusing any earlier host discovery import."""
    import providers
    return providers._load_host_profiles(Path(path), module_name, expected_fingerprint=fingerprint)


_NO_MEMBER = object()


def _plugin_member(obj: Any, name: str, *, base: type | None = None) -> Any:
    """Read the plugin's declaration without binding descriptors or exposing unchanged base members."""
    raw = inspect.getattr_static(obj, name, _NO_MEMBER)
    if base is not None and raw is inspect.getattr_static(base, name, _NO_MEMBER):
        return _NO_MEMBER
    return raw


def _host_unsupported_reason(profile: Any) -> str | None:
    """Why *profile* cannot run behind the plugin host (Hermes then refuses it), or None."""
    from providers.base import ProviderProfile
    if ("create_client" in vars(profile)
            or _plugin_member(type(profile), "create_client") is not ProviderProfile.create_client):
        return "it overrides create_client(), which returns a live SDK client"
    return None


def _extraction_entry(profile: Any) -> dict[str, Any]:
    reason = _host_unsupported_reason(profile)
    if reason is not None:
        return {"name": profile.name, "in_process": reason}
    return describe_profile(profile)


def describe_profile(profile: Any) -> dict[str, Any]:
    """Profile data (instance fields) plus the methods and callable fields that must run here."""
    from providers.base import ProviderProfile
    fields: dict[str, Any] = {}
    calls: dict[str, Any] = {}
    for name, value in vars(profile).items():
        if name.startswith("_"):
            continue
        if callable(value):
            calls[name] = {"async": is_async_callable(value), "sig": describe_signature(value), "field": True}
        else:
            fields[name] = encode(value)
    for name in dir(type(profile)):
        if name.startswith("_") or name in fields or name in calls:
            continue
        raw = _plugin_member(type(profile), name, base=ProviderProfile)
        if raw is _NO_MEMBER:
            continue
        attr = getattr(type(profile), name)
        if isinstance(raw, property) or not callable(attr):
            fields[name] = encode(getattr(profile, name))
            continue
        calls[name] = {"async": is_async_callable(attr), "sig": describe_signature(getattr(profile, name)),
                       "field": False}
    return {"name": profile.name, "type": type(profile).__name__, "fields": fields, "calls": calls}


def extract_profiles_main(path: str, module_name: str) -> int:
    """``--extract-profiles``: one-shot, credential-free; prints the profiles as JSON on stdout."""
    import json
    reader, writer = _take_protocol_streams()
    del reader
    import hermes_bootstrap
    try:
        payload = {"profiles": [_extraction_entry(p) for p in capture_profiles(path, module_name)]}
    except Exception as exc:
        payload = {"error": f"{type(exc).__name__}: {exc}"}
    writer.write(json.dumps(payload).encode("utf-8"))
    writer.flush()
    return 0


def main() -> int:
    reader, writer = _take_protocol_streams()
    import hermes_bootstrap
    from hermes_logging import DisplayNameFormatter
    stderr_handler = logging.StreamHandler(sys.stderr)
    stderr_handler.setFormatter(DisplayNameFormatter("%(levelname)s %(name)s: %(message)s"))
    logging.basicConfig(handlers=[stderr_handler], level=os.environ.get("HERMES_PLUGIN_HOST_LOG_LEVEL", "WARNING"))
    runtime = HostRuntime(reader, writer)
    from hermes_cli import plugin_events
    plugin_events._session_event_forwarder = runtime.session_event
    runtime.channel.start()
    runtime.stopped.wait()
    runtime.channel.close("host shutdown")
    return 0


if __name__ == "__main__":
    code = (extract_profiles_main(sys.argv[2], sys.argv[3]) if sys.argv[1:2] == ["--extract-profiles"]
            else main())
    sys.stderr.flush()
    # A plugin thread stuck in a handler must not keep the host alive once Hermes has gone.
    os._exit(code)
