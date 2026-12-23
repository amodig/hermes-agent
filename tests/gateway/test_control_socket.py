"""Tests for the gateway control socket (#92091 migration step 1)."""

import asyncio
import errno
import json
import socket
import sys
from pathlib import Path

import pytest

from gateway.control_socket import (
    CONTROL_PROTOCOL_VERSION,
    GatewayControlServer,
    identify_gateway,
    query_gateway_control,
    query_gateway_control_checked,
    resolve_client_socket_path,
    resolve_server_socket_path,
    windows_pipe_name,
)

pytestmark = pytest.mark.platforms("posix")  # Unix-socket transport; the named-pipe half is covered on the wine2e lane


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def home(tmp_path: Path) -> Path:
    d = tmp_path / "home" / ".hermes"
    d.mkdir(parents=True)
    return d


def _serve(home: Path, handlers=None):
    """Context helper: start a server in a fresh loop, yield inside coro."""
    return GatewayControlServer(home, verb_handlers=handlers)


# ---------------------------------------------------------------------------
# Path resolution
# ---------------------------------------------------------------------------

def test_short_home_binds_in_home(tmp_path: Path):
    # A home short enough for sun_path binds in-home with no pointer.
    # tmp_path can exceed the limit on CI runners, so build one in the
    # system temp root directly.
    import tempfile

    try:
        short_root = Path(tempfile.mkdtemp(prefix="hgw-", dir="/tmp"))
    except OSError:
        pytest.skip("/tmp not writable on this host")
    try:
        short_home = short_root / ".hermes"
        short_home.mkdir()
        assert len(str(short_home / "gateway.sock").encode()) <= 100
        bind, pointer = resolve_server_socket_path(short_home)
        assert bind == short_home / "gateway.sock"
        assert pointer is None
    finally:
        import shutil

        shutil.rmtree(short_root, ignore_errors=True)


def test_long_home_uses_pointer_fallback(tmp_path: Path):
    deep = tmp_path / ("x" * 120) / ".hermes"
    deep.mkdir(parents=True)
    bind, pointer = resolve_server_socket_path(deep)
    assert bind != deep / "gateway.sock"
    assert len(str(bind).encode()) <= 100
    assert pointer == deep / "gateway.sock.path"


def test_client_resolution_prefers_direct_then_pointer(home: Path, tmp_path: Path):
    assert resolve_client_socket_path(home) is None
    # pointer file to an existing socket-ish file
    target = tmp_path / "elsewhere.sock"
    target.touch()
    (home / "gateway.sock.path").write_text(str(target), encoding="utf-8")
    assert resolve_client_socket_path(home) == target
    # A private direct file wins over the pointer.
    direct = home / "gateway.sock"
    direct.touch(mode=0o600)
    assert resolve_client_socket_path(home) == direct


def test_windows_pipe_name_is_stable_and_home_scoped(tmp_path: Path):
    a = windows_pipe_name(tmp_path / "a")
    b = windows_pipe_name(tmp_path / "b")
    assert a.startswith(r"\\.\pipe\hermes-gateway-")
    assert a != b
    assert a == windows_pipe_name(tmp_path / "a")


# ---------------------------------------------------------------------------
# Server lifecycle + verbs (real sockets, real event loop)
# ---------------------------------------------------------------------------

def test_server_answers_identify_and_status(home: Path):
    async def scenario():
        server = GatewayControlServer(
            home,
            verb_handlers={
                "identify": lambda: {"pid": 4242, "code_sha": "abc123", "protocol": 1},
                "status": lambda: {"gateway_state": "running"},
            },
        )
        assert await server.start()
        try:
            loop = asyncio.get_running_loop()
            ident = await loop.run_in_executor(
                None, lambda: query_gateway_control(home, "identify")
            )
            status = await loop.run_in_executor(
                None, lambda: query_gateway_control(home, "status")
            )
            return ident, status
        finally:
            await server.stop()

    ident, status = _run(scenario())
    assert ident == {"pid": 4242, "code_sha": "abc123", "protocol": 1}
    assert status == {"gateway_state": "running"}


def test_identify_answers_from_identity_resolved_before_accepting(home: Path, monkeypatch):
    """A fresh process's first ``identify`` must not pay the code-identity git walk inside the
    client's deadline: the listener warms it before it accepts (a loaded Windows runner
    stretched that walk past the 5 s identify budget)."""
    from hermes_cli import version_info

    resolved = []

    def _resolve_once():
        resolved.append(True)
        return version_info.VersionInfo("1.2.3", "1.2.3", 0, "f" * 40, "main", "git")

    monkeypatch.setattr(version_info, "_cached_version_info", None)
    monkeypatch.setattr(version_info, "_stamp_or_none", _resolve_once)

    async def scenario():
        server = GatewayControlServer(home)
        assert await server.start()
        try:
            resolved_at_start = len(resolved)
            ident = await asyncio.get_running_loop().run_in_executor(None, lambda: identify_gateway(home))
            return resolved_at_start, ident
        finally:
            await server.stop()

    resolved_at_start, ident = _run(scenario())
    assert resolved_at_start == 1
    assert ident is not None and ident["code_sha"] == "f" * 40
    assert len(resolved) == 1


def test_process_record_is_built_before_the_listener_opens(home: Path, monkeypatch):
    """The first psutil process probe (``_build_pid_record``) is the other cold cost of a fresh
    ``identify``: the listener builds it before it opens, so no client's deadline pays it."""
    from gateway import control_socket, status

    order = []
    real_record = status._build_pid_record
    real_open = control_socket.GatewayControlServer._start_windows if sys.platform == "win32" \
        else control_socket.GatewayControlServer._start_posix

    def _record():
        order.append("pid_record")
        return real_record()

    async def _open(self):
        order.append("listener")
        return await real_open(self)

    monkeypatch.setattr(status, "_build_pid_record", _record)
    monkeypatch.setattr(control_socket.GatewayControlServer,
                        "_start_windows" if sys.platform == "win32" else "_start_posix", _open)

    async def scenario():
        server = GatewayControlServer(home)
        assert await server.start()
        await server.stop()

    _run(scenario())
    assert order[:2] == ["pid_record", "listener"], order


def test_unknown_verb_and_malformed_request(home: Path):
    async def scenario():
        server = GatewayControlServer(
            home, verb_handlers={"identify": lambda: {"pid": 1}}
        )
        assert await server.start()
        try:
            loop = asyncio.get_running_loop()
            unknown = await loop.run_in_executor(
                None, lambda: query_gateway_control(home, "restart")
            )

            def raw_garbage():
                path = resolve_client_socket_path(home)
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
                    s.settimeout(2)
                    s.connect(str(path))
                    s.sendall(b"this is not json\n")
                    return s.recv(65536)

            garbage_reply = await loop.run_in_executor(None, raw_garbage)
            return unknown, garbage_reply
        finally:
            await server.stop()

    unknown, garbage_reply = _run(scenario())
    # unknown verb → ok:false → client returns None (fallback signal)
    assert unknown is None
    payload = json.loads(garbage_reply.decode())
    assert payload["ok"] is False
    assert payload["protocol"] == CONTROL_PROTOCOL_VERSION


def test_verb_handler_receives_params(home: Path):
    """A handler declaring a ``params`` argument is called with the request's params dict; a bare
    handler is still called with no args (backward compat for identify/status/rescan)."""
    received = {}

    def with_params(params):
        received.update(params)
        return {"echo": params}

    def bare():
        return {"ok": 1}

    async def scenario():
        server = GatewayControlServer(
            home, verb_handlers={"with-params": with_params, "bare": bare})
        assert await server.start()
        try:
            loop = asyncio.get_running_loop()
            got = await loop.run_in_executor(
                None, lambda: query_gateway_control(
                    home, "with-params", params={"old": "a", "new": "b"}))
            bare_ok = await loop.run_in_executor(
                None, lambda: query_gateway_control(home, "bare"))
            return got, bare_ok
        finally:
            await server.stop()

    got, bare_ok = _run(scenario())
    assert got == {"echo": {"old": "a", "new": "b"}}
    assert received == {"old": "a", "new": "b"}
    assert bare_ok == {"ok": 1}


def test_stop_removes_socket_and_pointer(home: Path):
    async def scenario():
        server = GatewayControlServer(
            home, verb_handlers={"identify": lambda: {"pid": 1}}
        )
        assert await server.start()
        bind, _ = resolve_server_socket_path(home)
        assert bind.exists()
        await server.stop()
        return bind

    bind = _run(scenario())
    assert not bind.exists()
    assert resolve_client_socket_path(home) is None
    # queries after stop cleanly return None
    assert query_gateway_control(home, "identify") is None


def test_stale_socket_file_is_replaced_on_bind(home: Path):
    # Plant the stale file at wherever the server will actually bind
    # (in-home OR the temp-dir fallback, depending on path length).
    bind, _ = resolve_server_socket_path(home)
    bind.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    bind.touch()  # crashed predecessor's leftover

    async def scenario():
        server = GatewayControlServer(
            home, verb_handlers={"identify": lambda: {"pid": 7}}
        )
        assert await server.start()
        try:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(None, lambda: identify_gateway(home))
        finally:
            await server.stop()

    assert _run(scenario()) == {"pid": 7}


@pytest.fixture()
def short_home():
    """A home short enough that the server binds IN-HOME (no pointer fallback).

    pytest's tmp_path can exceed sun_path on macOS/CI, in which case the
    server already uses the temp-dir fallback and an in-home bind refusal can
    never be exercised — so build the home directly under /tmp, like
    test_short_home_binds_in_home does.
    """
    import shutil
    import tempfile
    try:
        root = Path(tempfile.mkdtemp(prefix="hgw-", dir="/tmp"))
    except OSError:
        pytest.skip("/tmp not writable on this host")
    home = root / ".hermes"
    home.mkdir()
    if resolve_server_socket_path(home)[1] is not None:
        shutil.rmtree(root, ignore_errors=True)
        pytest.skip("even /tmp yields a too-long socket path here")
    try:
        yield home
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _refusing_start_unix_server(monkeypatch, *, refuse_under: Path, err: int):
    """start_unix_server that refuses paths under ``refuse_under`` with ``err``
    and otherwise delegates — the behaviour of a Docker Desktop bind mount."""
    real = asyncio.start_unix_server
    attempts: list[str] = []

    async def fake(client_connected_cb, path=None, **kwargs):
        attempts.append(str(path))
        if Path(path).is_relative_to(refuse_under):
            raise OSError(err, "Operation not supported" if err == errno.EOPNOTSUPP else "refused")
        return await real(client_connected_cb, path=path, **kwargs)

    monkeypatch.setattr(asyncio, "start_unix_server", fake)
    return attempts


def test_home_refusing_sockets_listens_on_private_fallback_both_clients_reach(short_home: Path, monkeypatch):
    """Docker Desktop bind mount (#123761): the in-home path refuses the socket and a socket inode an
    earlier container left there cannot even be stat'ed. The listener moves to the private temp-dir
    socket + 0600 pointer, and both the authenticated discovery client and the legacy client reach it."""
    import os
    import stat

    from hermes_cli.gateway_runtime_discovery import query_identify

    home = short_home.resolve()  # the server resolves its home; macOS /tmp is a symlink to /private/tmp
    home.chmod(0o700)
    stale = home / "gateway.sock"
    attempts = _refusing_start_unix_server(monkeypatch, refuse_under=home, err=errno.EOPNOTSUPP)
    for name in ("lstat", "stat"):
        real = getattr(os, name)

        def unstatable(path, *a, _real=real, **k):
            if os.fspath(path) == str(stale):
                raise OSError(errno.EOPNOTSUPP, "Operation not supported", str(stale))
            return _real(path, *a, **k)

        monkeypatch.setattr(os, name, unstatable)

    async def scenario():
        server = GatewayControlServer(home, verb_handlers={"identify": lambda: {"pid": 11}})
        assert await server.start()
        try:
            pointer = home / "gateway.sock.path"
            target = Path(pointer.read_text(encoding="utf-8-sig"))
            assert server._bind_path == target and target.name == "control.sock"
            assert stat.S_IMODE(pointer.lstat().st_mode) == 0o600
            assert stat.S_IMODE(target.parent.lstat().st_mode) == 0o700
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(None, lambda: (query_identify(home, timeout=3), identify_gateway(home)))
        finally:
            await server.stop()

    assert _run(scenario()) == ({"pid": 11}, {"pid": 11})
    assert attempts[-1].endswith("/control.sock")  # the in-home attempt, if made, was refused
    assert not (home / "gateway.sock.path").exists()


@pytest.mark.parametrize("live", [True, False])
def test_unstatable_socket_in_home_is_replaced_only_when_stale(short_home: Path, monkeypatch, live):
    """Docker Desktop bind mount (#167097): a socket left by a killed container cannot be stat'ed,
    yet bind() hits EADDRINUSE and unlink() removes it. A live sibling must keep failing loudly."""
    import os

    home = short_home.resolve()  # match the server's resolved home (macOS /tmp -> /private/tmp)
    path = str(home / "gateway.sock")
    left = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    left.bind(path)
    if live:
        left.listen()
    else:
        left.close()
    hidden = [True]
    for name in ("lstat", "stat"):
        def unstatable(p, *a, _real=getattr(os, name), **k):
            if hidden[0] and os.fspath(p) == path:
                raise FileNotFoundError(errno.ENOENT, "No such file or directory", path)
            return _real(p, *a, **k)
        monkeypatch.setattr(os, name, unstatable)

    def unlink(p, *a, _real=os.unlink, **k):
        hidden[0] = hidden[0] and os.fspath(p) != path
        return _real(p, *a, **k)
    monkeypatch.setattr(os, "unlink", unlink)

    async def scenario():
        server = GatewayControlServer(home, verb_handlers={"identify": lambda: {"pid": 13}})
        if not await server.start():
            return None
        try:
            return await asyncio.get_running_loop().run_in_executor(None, lambda: identify_gateway(home))
        finally:
            await server.stop()

    try:
        assert _run(scenario()) == (None if live else {"pid": 13})
        assert hidden[0] is live  # the live listener's socket is never unlinked
    finally:
        left.close()
    assert not (home / "gateway.sock.path").exists()


def test_long_home_end_to_end_via_pointer(tmp_path: Path):
    deep = tmp_path / ("p" * 120) / ".hermes"
    deep.mkdir(parents=True)

    async def scenario():
        server = GatewayControlServer(
            deep, verb_handlers={"identify": lambda: {"pid": 9}}
        )
        assert await server.start()
        try:
            assert (deep / "gateway.sock.path").is_file()
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(None, lambda: identify_gateway(deep))
        finally:
            await server.stop()

    assert _run(scenario()) == {"pid": 9}
    assert not (deep / "gateway.sock.path").exists()


def test_no_socket_returns_none_fast(home: Path):
    assert identify_gateway(home) is None
    assert query_gateway_control(home, "status") is None


def test_default_identify_payload_shape(home: Path, monkeypatch):
    """The real identify handler carries the fleet-consumer contract fields."""
    monkeypatch.setenv("HERMES_HOME", str(home))

    async def scenario():
        server = GatewayControlServer(home)  # default handlers
        assert await server.start()
        try:
            loop = asyncio.get_running_loop()
            # Check the payload contract, not cold metadata collection latency.
            return await loop.run_in_executor(None, lambda: identify_gateway(home, timeout=10))
        finally:
            await server.stop()

    ident = _run(scenario())
    assert ident is not None
    assert ident["protocol"] == CONTROL_PROTOCOL_VERSION
    assert ident["pid"] == __import__("os").getpid()
    # contract keys exist even when values are None/absent-degradable
    for key in ("hermes_home", "supervisor", "kind", "start_time"):
        assert key in ident
    assert ident["supervisor"] in {
        "systemd",
        "launchd",
        "desktop",
        "external",
        "manual",
    }


# ---------------------------------------------------------------------------
# Consumer integration: fleet matrix + inventory prefer socket, fall back
# ---------------------------------------------------------------------------

def _fake_identity(pid: int, sha: str):
    return {
        "protocol": 1,
        "pid": pid,
        "code_sha": sha,
        "code_version": "9.9.9",
        "supervisor": "systemd",
        "kind": "hermes-gateway",
    }


def test_collect_fleet_versions_prefers_socket(tmp_path: Path, monkeypatch):
    import hermes_cli.update_receipt as ur

    home = tmp_path / ".hermes"
    home.mkdir()

    monkeypatch.setattr(
        "hermes_cli.version_info.get_code_identity",
        lambda refresh=False: {"sha": "HEADSHA", "version": "1.0"},
    )
    monkeypatch.setattr(
        "hermes_cli.profiles._get_default_hermes_home", lambda: home
    )
    monkeypatch.setattr(
        "hermes_cli.profiles._get_profiles_root", lambda: tmp_path / "no-profiles"
    )
    # stale state file that would report a WRONG pid — socket must win
    (home / "gateway_state.json").write_text(
        json.dumps({"pid": 1, "code_sha": "stalefile", "kind": "hermes-gateway"})
    )
    monkeypatch.setattr(
        "gateway.control_socket.identify_gateway",
        lambda h, **kw: _fake_identity(31337, "HEADSHA"),
    )

    fleet = ur.collect_fleet_versions()
    assert len(fleet) == 1
    entry = fleet[0]
    assert entry["pid"] == 31337
    assert entry["state"] == "current"
    assert entry["source"] == "socket"


def test_collect_fleet_versions_falls_back_to_state_file(tmp_path: Path, monkeypatch):
    """Without a socket answer the state file is a fallback claim, not an identity.

    A live PID that is not the home's verified gateway (here: this pytest
    process wrote the record) stays visible as ``unknown`` with no
    self-reported sha; only the verified gateway PID is classified
    ``current``/``stale`` from the file (#110420).
    """
    import os

    import hermes_cli.update_receipt as ur

    home = tmp_path / ".hermes"
    home.mkdir()

    monkeypatch.setattr(
        "hermes_cli.version_info.get_code_identity",
        lambda refresh=False: {"sha": "HEADSHA", "version": "1.0"},
    )
    monkeypatch.setattr(
        "hermes_cli.profiles._get_default_hermes_home", lambda: home
    )
    monkeypatch.setattr(
        "hermes_cli.profiles._get_profiles_root", lambda: tmp_path / "no-profiles"
    )
    monkeypatch.setattr(
        "gateway.control_socket.identify_gateway", lambda h, **kw: None
    )
    # The fallback classifier compares the served checkout with the updater's.
    # Pin that to this checkout: the real probe reads the pytest process's own
    # VIRTUAL_ENV, which points at a different checkout when testing a worktree.
    monkeypatch.setattr(
        "hermes_cli.update_receipt._gateway_code_root",
        lambda pid, home: ur._updater_code_root(),
    )
    (home / "gateway_state.json").write_text(
        json.dumps(
            {
                "pid": os.getpid(),  # a live pid so _pid_exists passes
                "code_sha": "OLDSHA",
                "kind": "hermes-gateway",
            }
        )
    )

    fleet = ur.collect_fleet_versions()
    assert len(fleet) == 1
    assert fleet[0]["pid"] == os.getpid()
    assert fleet[0]["state"] == "unknown"
    assert fleet[0]["code_sha"] is None
    assert "source" not in fleet[0]

    # Same file, but the profile's identity resolver verifies this PID as the
    # gateway: the fallback may now classify from the stamped sha.
    monkeypatch.setattr(
        "gateway.status.live_gateway_pid_for_home", lambda h: os.getpid()
    )
    fleet = ur.collect_fleet_versions()
    assert len(fleet) == 1
    assert fleet[0]["state"] == "stale"
    assert fleet[0]["code_sha"] == "OLDSHA"
    assert "source" not in fleet[0]


def test_runtime_inventory_dedupes_same_pid_across_homes(tmp_path: Path, monkeypatch):
    """One multiplex gateway answering identify for two profile homes must
    yield exactly ONE runtime record (reviewer point on #92447)."""
    import hermes_cli.update_inventory as ui

    home = tmp_path / ".hermes"
    home.mkdir()
    profiles_root = tmp_path / "profiles"
    (profiles_root / "coder").mkdir(parents=True)

    monkeypatch.setattr(
        "hermes_cli.profiles._get_default_hermes_home", lambda: home
    )
    monkeypatch.setattr(
        "hermes_cli.profiles._get_profiles_root", lambda: profiles_root
    )
    monkeypatch.setattr(
        "hermes_cli.gateway._get_service_pids", lambda all_profiles=False: set()
    )
    monkeypatch.setattr(
        "hermes_cli.gateway.find_profile_gateway_processes", list
    )
    monkeypatch.setattr(
        "gateway.control_socket.identify_gateway",
        lambda h, **kw: _fake_identity(777, "SHA777"),
    )

    plan = ui.collect_runtime_inventory()
    gws = [r for r in plan.runtimes if r.kind == "gateway"]
    assert len(gws) == 1, [r.__dict__ for r in gws]
    assert gws[0].pid == 777


def test_runtime_inventory_prefers_socket_supervisor(tmp_path: Path, monkeypatch):
    import hermes_cli.update_inventory as ui

    home = tmp_path / ".hermes"
    home.mkdir()

    monkeypatch.setattr(
        "hermes_cli.profiles._get_default_hermes_home", lambda: home
    )
    monkeypatch.setattr(
        "hermes_cli.profiles._get_profiles_root", lambda: tmp_path / "no-profiles"
    )
    monkeypatch.setattr(
        "hermes_cli.gateway._get_service_pids", lambda all_profiles=False: set()
    )
    monkeypatch.setattr(
        "hermes_cli.gateway.find_profile_gateway_processes", list
    )
    monkeypatch.setattr(
        "gateway.control_socket.identify_gateway",
        lambda h, **kw: _fake_identity(555, "SHA555"),
    )

    plan = ui.collect_runtime_inventory()
    gws = [r for r in plan.runtimes if r.kind == "gateway"]
    assert len(gws) == 1
    assert gws[0].pid == 555
    # supervisor comes from the gateway's own declaration, not a PID scan
    assert gws[0].supervisor == "systemd"
    assert gws[0].code_sha == "SHA555"


def test_windows_pipe_query_is_bounded_when_the_peer_never_answers(home: Path, monkeypatch):
    """#132547: a pipe handle read cannot time out on its own; the query must still return None at its bound."""
    import threading
    import time

    from gateway import control_socket

    released = threading.Event()

    def _silent_native_client(_home, _request, _timeout):  # accepts the request, never answers
        released.wait(10)
        return b""

    monkeypatch.setattr("gateway.runtime_bootstrap_windows.query_runtime_control", _silent_native_client)
    start = time.monotonic()
    try:
        assert control_socket._query_windows_pipe(home, b"{}\n", 0.3) is None
        assert time.monotonic() - start < 2.0
    finally:
        released.set()


def test_historical_irc_request_native_socket_profile_scope_and_disconnect(home, monkeypatch):
    """An explicitly installed legacy handler with a fake adapter, not gateway bootstrap."""
    PEER_ADDRESS = "agent-jeeves/0f5e4d3c-2b1a-8c9d-8e7f-6a5b4c3d2e1f"
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from gateway.config import Platform
    from gateway.irc_coordination import irc_request_verb
    from hermes_constants import get_hermes_home, set_hermes_home_override, reset_hermes_home_override
    import gateway.run

    @asynccontextmanager
    async def scope(profile_home):
        token = set_hermes_home_override(str(profile_home))
        try:
            yield
        finally:
            reset_hermes_home_override(token)

    monkeypatch.setattr(gateway.run, "_async_profile_runtime_scope", scope)

    async def scenario():
        calls = []
        started, unwound = asyncio.Event(), asyncio.Event()

        async def request_peer(target, question, *, request_id):
            calls.append((get_hermes_home(), target))
            if question == "wait":
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    unwound.set()
            return {"requestId": request_id, "account": target.split("/")[0], "status": "ok",
                    "text": "untrusted peer data", "untrusted": True}

        adapter = SimpleNamespace(coordination=True, is_connected=True, request_peer=request_peer)
        homes = {name: home / name for name in ("alpha", "beta")}

        runner = SimpleNamespace(
            served_profile_names=lambda: list(homes), _served_profile_homes=homes,
            _primary_profile_name="alpha", adapters={Platform("irc"): adapter},
            _profile_adapters={"beta": {Platform("irc"): adapter}},
            _async_scope_or_null=lambda factory, path: factory(path))
        handler = irc_request_verb(runner, asyncio.get_running_loop())
        server = GatewayControlServer(home, verb_handlers={"irc-request": handler})
        assert await server.start()
        try:
            for profile in ("alpha", "beta", "alpha"):
                result = await asyncio.to_thread(
                    query_gateway_control, home, "irc-request",
                    params={"profile": profile, "target": PEER_ADDRESS, "question": "hello"}, timeout=3)
                assert result["status"] == "ok" and result["account"] == "agent-jeeves"
            assert [call[0] for call in calls] == [homes["alpha"], homes["beta"], homes["alpha"]]
            for params, error in [
                ({"profile": "other", "target": PEER_ADDRESS, "question": "hello"}, "unavailable"),
                ({"profile": "alpha", "target": "agent-*", "question": "hello"}, "invalid-request"),
                ({"profile": "alpha", "target": PEER_ADDRESS, "question": "x" * 1801}, "request-too-long"),
            ]:
                result = await asyncio.to_thread(query_gateway_control, home, "irc-request", params=params, timeout=3)
                assert result["error"] == error
            reader, writer = await asyncio.open_unix_connection(str(resolve_client_socket_path(home)))
            writer.write(json.dumps({"protocol": 1, "verb": "irc-request", "params": {
                "profile": "alpha", "target": PEER_ADDRESS, "question": "wait"}}).encode() + b"\n")
            await writer.drain()
            await asyncio.wait_for(started.wait(), 3)
            writer.close()
            await writer.wait_closed()
            await asyncio.wait_for(unwound.wait(), 3)
        finally:
            await server.stop()

    _run(scenario())


def test_legacy_verb_answers_half_closed_client(home):
    async def scenario():
        server = GatewayControlServer(home, verb_handlers={"legacy": lambda: {"value": 1}})
        assert await server.start()
        try:
            reader, writer = await asyncio.open_unix_connection(str(resolve_client_socket_path(home)))
            writer.write(b'{"verb":"legacy","protocol":1}\n')
            await writer.drain()
            writer.write_eof()
            response = json.loads(await asyncio.wait_for(reader.readline(), 3))
            assert response["result"] == {"value": 1}
            writer.close()
            await writer.wait_closed()
        finally:
            await server.stop()
    _run(scenario())


@pytest.mark.parametrize("exit_mode", ["success", "error", "timeout", "disconnect", "cancel", "shutdown"])
def test_historical_concurrent_irc_waits_leave_default_executor_and_other_verbs_live(home, monkeypatch, exit_mode):
    """Exercise the wait pool with a fake legacy-handler transport fixture."""
    import concurrent.futures
    import threading
    from contextlib import asynccontextmanager
    PEER_ADDRESS = "agent-jeeves/0f5e4d3c-2b1a-8c9d-8e7f-6a5b4c3d2e1f"
    from types import SimpleNamespace
    import gateway.control_socket as control
    from gateway.config import Platform
    import gateway.irc_coordination as coordination
    import gateway.run

    assert coordination.CONTROL_TIMEOUT == 65
    if exit_mode == "timeout":
        monkeypatch.setattr(coordination, "CONTROL_TIMEOUT", 5.0)

    async def scenario():
        loop = asyncio.get_running_loop()
        default_workers = 2
        loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(
            max_workers=default_workers, thread_name_prefix="shared-default"))
        private_workers = control._IRC_WAIT_WORKERS
        count = max(default_workers, private_workers) * 2
        release, started = asyncio.Event(), asyncio.Event()
        scope_threads, wait_threads, submitted, handlers, clients = [], [], [], [], []
        request_tasks = []
        active = set()
        fail = exit_mode == "error"

        @asynccontextmanager
        async def scope(profile_home):
            # The real scope initializer also needs to_thread: this is the deadlock edge.
            await asyncio.to_thread(lambda: scope_threads.append(threading.current_thread().name))
            yield

        monkeypatch.setattr(gateway.run, "_async_profile_runtime_scope", scope)

        async def request_peer(target, question, *, request_id):
            request_tasks.append(asyncio.current_task())
            active.add(request_id)
            if len(active) == private_workers:
                started.set()
            try:
                await release.wait()
                if fail:
                    raise RuntimeError("synthetic provider failure")
                return {"requestId": request_id, "account": target, "status": "ok", "text": "synthetic reply"}
            finally:
                active.discard(request_id)

        adapter = SimpleNamespace(coordination=True, is_connected=True, request_peer=request_peer)
        homes = {f"profile-{index}": home / f"profile-{index}" for index in range(count)}
        runner = SimpleNamespace(
            served_profile_names=lambda: list(homes), _served_profile_homes=homes,
            _primary_profile_name="profile-0", adapters={Platform("irc"): adapter},
            _profile_adapters={name: {Platform("irc"): adapter} for name in homes if name != "profile-0"},
            _async_scope_or_null=lambda factory, path: factory(path))
        verb = coordination.irc_request_verb(runner, loop)

        def handler(params, *, cancelled):
            wait_threads.append(threading.current_thread().name)
            return verb(params, cancelled=cancelled)

        server = GatewayControlServer(home, verb_handlers={
            "irc-request": handler, "status": lambda: {"alive": True}})
        # Record real concurrent futures, so cancellation assertions wait for actual thread exit.
        pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=private_workers, thread_name_prefix="hermes-irc-control")
        submit = pool.submit

        def record_submit(*args, **kwargs):
            future = submit(*args, **kwargs)
            submitted.append(future)
            return future

        monkeypatch.setattr(pool, "submit", record_submit)
        server._irc_executor = pool
        run_request = server._run_request_line

        async def tracked(raw, peer_subject, *, cancelled):
            if json.loads(raw).get("verb") == "irc-request":
                handlers.append(asyncio.current_task())
            return await run_request(raw, peer_subject, cancelled=cancelled)

        monkeypatch.setattr(server, "_run_request_line", tracked)
        assert await server.start()

        async def send(verb, index=0):
            reader, writer = await asyncio.open_unix_connection(str(resolve_client_socket_path(home)))
            clients.append(writer)
            writer.write(json.dumps({"protocol": 1, "id": index, "verb": verb, "params": {
                "profile": f"profile-{index}", "target": PEER_ADDRESS, "question": "hold"}}).encode() + b"\n")
            await writer.drain()
            return asyncio.create_task(reader.readline())

        try:
            replies = await asyncio.gather(*(send("irc-request", index) for index in range(count)))
            await asyncio.wait_for(started.wait(), 3)
            assert len(scope_threads) == private_workers
            assert all(name.startswith("shared-default") for name in scope_threads)
            assert all(name.startswith("hermes-irc-control") for name in wait_threads)
            assert await asyncio.wait_for(asyncio.to_thread(lambda: "default pool live"), 1) == "default pool live"
            status = await send("status")
            assert json.loads(await asyncio.wait_for(status, 1))["result"] == {"alive": True}
            assert len(active) == private_workers  # Other verbs replied while all private waits were outstanding.
            early = asyncio.as_completed(replies)
            for _ in range(count - private_workers):
                assert json.loads(await asyncio.wait_for(next(early), 1))["error"] == "busy"
            if exit_mode == "disconnect":
                for writer in clients:
                    writer.close()
            elif exit_mode == "cancel":
                for task in handlers:
                    if not task.done():
                        task.cancel()
            elif exit_mode == "shutdown":
                await asyncio.wait_for(server.stop(), 3)
            elif exit_mode != "timeout":
                release.set()
            raw = await asyncio.wait_for(asyncio.gather(*replies), 7)
            responses = [json.loads(line) if line else None for line in raw]
            assert sum(reply is not None and reply.get("error") == "busy" for reply in responses) == count - private_workers
            for reply in responses:
                if reply is None:
                    assert exit_mode in {"disconnect", "cancel"}
                elif reply.get("ok"):
                    result = reply["result"]
                    if exit_mode == "success":
                        assert result["status"] == "ok"
                    else:
                        assert result["error"] in {"cancelled", "timeout", "unavailable"}
                else:
                    assert reply["error"] in {"busy", "timeout"}
            await asyncio.wait_for(asyncio.gather(
                *(asyncio.wrap_future(future) for future in submitted), return_exceptions=True), 3)
            # Cancelling a concurrent future schedules loop cancellation; thread exit is not
            # acknowledgement that the coroutine's finally has run. Await that separately.
            _, pending = await asyncio.wait(request_tasks, timeout=3)
            assert not pending
            assert not active and all(future.done() for future in submitted)
            if exit_mode == "shutdown":
                assert await server.start()
            # All four permits—not just one—must be usable after every exit path.
            started.clear()
            release.clear()
            fail = False
            fresh = await asyncio.gather(*(send("irc-request", index) for index in range(private_workers)))
            await asyncio.wait_for(started.wait(), 3)
            release.set()
            results = await asyncio.wait_for(asyncio.gather(*fresh), 3)
            assert all(json.loads(line)["result"]["status"] == "ok" for line in results)
        finally:
            release.set()
            for writer in clients:
                writer.close()
            await server.stop()

    _run(scenario())


def test_irc_advisory_verbs_initialize_secondary_profiles_with_one_default_worker(home, monkeypatch):
    import concurrent.futures
    import threading
    from types import SimpleNamespace
    import gateway.run
    from gateway.irc_coordination import (
        irc_read_verb, irc_send_verb, irc_status_verb,
    )
    from agent.secret_scope import get_secret
    from gateway.config import GatewayConfig, Platform
    from gateway.profile_routing import parse_profile_routes
    from hermes_constants import get_hermes_home

    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: home.parent)
    monkeypatch.setattr("hermes_cli.managed_scope.load_managed_env", lambda: {})
    scope_threads = []
    load_scope = gateway.run._load_profile_secret_scope

    def recorded_scope(profile_home):
        scope_threads.append(threading.current_thread().name)
        return load_scope(profile_home)

    monkeypatch.setattr(gateway.run, "_load_profile_secret_scope", recorded_scope)

    peer = "agent-jeeves/0f5e4d3c-2b1a-8c9d-8e7f-6a5b4c3d2e1f"

    async def scenario():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="single-default"))
        calls = []

        def make_adapter(profile):
            inbox = []

            def check_scope():
                assert get_hermes_home() == homes[profile]
                assert get_secret("IRC_SCOPE_SENTINEL") == profile
                calls.append(profile)

            async def send_note(target, text, *, note_id=None):
                check_scope()
                inbox.append({"kind": "note", "id": note_id, "account": "peer", "target": target,
                              "serverTime": "t", "text": text, "untrusted": True})
                return {"noteId": note_id, "target": target, "status": "sent"}

            def read_inbox(limit=10):
                check_scope()
                return {"untrusted": True, "entries": inbox[-limit:]}

            def status_payload():
                check_scope()
                return {"connected": True, "address": f"{profile}/session",
                        "sessionId": "session", "peers": []}

            return SimpleNamespace(coordination=True, is_connected=True,
                                   send_note=send_note, read_inbox=read_inbox, status_payload=status_payload)

        homes = {name: home / "profiles" / name for name in ("alpha", "beta", "ops")}
        for name, profile_home in homes.items():
            profile_home.mkdir(parents=True)
            (profile_home / ".env").write_text(f"IRC_SCOPE_SENTINEL={name}\n")
        runner = object.__new__(gateway.run.GatewayRunner)
        runner._served_profile_homes = homes
        runner._primary_profile_name = "alpha"
        runner.config = GatewayConfig(multiplex_profiles=True)
        runner.config.profile_routes = parse_profile_routes([
            {"name": "ops-dm", "platform": "telegram", "profile": "ops", "chat_id": "72719239"}])
        runner.adapters = {Platform("irc"): make_adapter("alpha"), Platform.TELEGRAM: object()}
        runner._profile_adapters = {"beta": {Platform("irc"): make_adapter("beta")}, "ops": {}}
        monkeypatch.setattr(gateway.run, "_multiplex_profile_homes", lambda config: list(homes.items()))
        # Real runner message routing borrows the primary bot even for IRC. The control
        # verbs must require ownership, without changing shared-bot Telegram delivery.
        assert runner._is_shared_bot_satellite("ops")
        assert runner._authorization_adapter(Platform("irc"), "ops") is runner.adapters[Platform("irc")]
        assert runner._authorization_adapter(Platform.TELEGRAM, "ops") is runner.adapters[Platform.TELEGRAM]
        server = GatewayControlServer(home, verb_handlers={
            "irc-status": irc_status_verb(runner, loop),
            "irc-read": irc_read_verb(runner, loop),
            "irc-send": irc_send_verb(runner, loop),
        })
        assert await server.start()

        async def call(verb, profile, **params):
            # The async client must not itself occupy the sole default worker.
            reader, writer = await asyncio.open_unix_connection(str(resolve_client_socket_path(home)))
            try:
                writer.write(json.dumps({"verb": verb, "params": {"profile": profile, **params}}).encode() + b"\n")
                await writer.drain()
                response = json.loads(await asyncio.wait_for(reader.readline(), 3))
                assert response["ok"], response
                return response["result"]
            finally:
                writer.close()
                await writer.wait_closed()

        try:
            for profile in ("alpha", "beta", "alpha"):
                assert (await call("irc-read", profile))["entries"] == []
                status = await call("irc-status", profile)
                assert status["address"] == f"{profile}/session" and status["peers"] == []
            sent = await call("irc-send", "alpha", target=peer, text="alpha note")
            assert sent["status"] == "sent" and sent["target"] == peer
            await call("irc-send", "beta", target="*", text="beta note")
            assert [e["text"] for e in (await call("irc-read", "alpha"))["entries"]] == ["alpha note"]
            assert [e["text"] for e in (await call("irc-read", "beta"))["entries"]] == ["beta note"]
            assert (await call("irc-read", "alpha", limit=0))["error"] == "invalid-limit"
            assert (await call("irc-send", "alpha", target="agent-jeeves", text="x"))["error"] == "invalid-target"
            assert (await call("irc-status", "other"))["error"] == "unavailable"
            calls_before = list(calls)
            for verb, params in (
                ("irc-status", {}), ("irc-read", {}),
                ("irc-send", {"target": "*", "text": "must not reach primary"}),
            ):
                assert (await call(verb, "ops", **params))["error"] == "unavailable"
            assert calls == calls_before
            assert [e["text"] for e in (await call("irc-read", "alpha"))["entries"]] == ["alpha note"]
            assert runner._authorization_adapter(Platform.TELEGRAM, "ops") is runner.adapters[Platform.TELEGRAM]
            assert scope_threads and all(name.startswith("single-default") for name in scope_threads)
            assert get_hermes_home() == home  # Each profile scope unwound on the loop.
        finally:
            await server.stop()

    _run(scenario())



def test_query_gateway_control_checked_distinguishes_absent_stale_from_post_connect_timeout(home: Path):
    """Absent or stale sockets report ``reached=False`` (safe to start/retry); a live server that
    times out or replies ``ok: false`` reports ``reached=True`` (do not retry non-idempotent verbs)."""
    import threading

    # 1. Absent socket -> (None, False)
    assert query_gateway_control_checked(home, "identify", timeout=0.5) == (None, False)

    # 2. Stale (unlistening) Unix socket -> ConnectionRefusedError on connect -> (None, False)
    bind, pointer = resolve_server_socket_path(home)
    bind.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
        stale.bind(str(bind))
    if pointer is not None:
        pointer.write_text(str(bind), encoding="utf-8")
    assert resolve_client_socket_path(home) == bind
    assert query_gateway_control_checked(home, "identify", timeout=0.5) == (None, False)

    release = threading.Event()
    calls = []

    def slow_handler():
        calls.append(1)
        release.wait(5)
        return {"done": True}

    async def scenario():
        server = GatewayControlServer(home, verb_handlers={"slow": slow_handler, "fast": lambda: {"ok": 1}})
        assert await server.start()
        try:
            loop = asyncio.get_running_loop()
            timed_out = await loop.run_in_executor(
                None, lambda: query_gateway_control_checked(home, "slow", timeout=0.2)
            )
            unknown = await loop.run_in_executor(
                None, lambda: query_gateway_control_checked(home, "no-such-verb", timeout=0.5)
            )
            ok = await loop.run_in_executor(
                None, lambda: query_gateway_control_checked(home, "fast", timeout=0.5)
            )
            return timed_out, unknown, ok
        finally:
            release.set()
            await server.stop()

    timed_out, unknown, ok = _run(scenario())
    assert len(calls) == 1
    assert timed_out == (None, True)
    assert unknown == (None, True)
    assert ok == ({"ok": 1}, True)


def test_query_windows_pipe_with_status_classifies_absent_vs_timeout(home: Path, monkeypatch):
    """Windows pipe helper treats absent/inaccessible pipe as ``reached=False`` and timeout/hang
    as ``reached=True``."""
    import threading

    from gateway import control_socket

    monkeypatch.setattr(
        "gateway.runtime_bootstrap_windows.query_runtime_control",
        lambda *_a: (_ for _ in ()).throw(FileNotFoundError("runtime control pipe absent")),
    )
    assert control_socket._query_windows_pipe_with_status(home, b"{}\n", 0.5) == (None, False)

    monkeypatch.setattr(
        "gateway.runtime_bootstrap_windows.query_runtime_control",
        lambda *_a: (_ for _ in ()).throw(PermissionError("runtime control pipe inaccessible")),
    )
    assert control_socket._query_windows_pipe_with_status(home, b"{}\n", 0.5) == (None, False)
    assert control_socket._query_windows_pipe_with_status(home, b"{}\n", 0.5, require_absent_pipe=True) == (None, True)

    monkeypatch.setattr(
        "gateway.runtime_bootstrap_windows.query_runtime_control",
        lambda *_a: (_ for _ in ()).throw(TimeoutError("runtime control deadline exceeded")),
    )
    assert control_socket._query_windows_pipe_with_status(home, b"{}\n", 0.5) == (None, True)

    released = threading.Event()
    monkeypatch.setattr(
        "gateway.runtime_bootstrap_windows.query_runtime_control",
        lambda *_a: (released.wait(10), b"")[1],
    )
    try:
        assert control_socket._query_windows_pipe_with_status(home, b"{}\n", 0.2) == (None, True)
    finally:
        released.set()

    raw = b'{"ok":true,"result":{"pid":1}}\n'
    monkeypatch.setattr("gateway.runtime_bootstrap_windows.query_runtime_control", lambda *_a: raw)
    assert control_socket._query_windows_pipe_with_status(home, b"{}\n", 0.5) == (raw, True)
