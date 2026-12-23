"""Regression tests for #85125 Phase 4b (terminal flavor of the #71148 class).

LocalEnvironment._kill_process kills the process GROUP (SIGTERM -> wait ->
SIGKILL).  A descendant that called ``setsid`` escapes the group and survives
the group-kill — the local sibling of issue #84967.  The fix snapshots the
descendant set via psutil BEFORE the first signal (children reparent to init
after the parent dies, so a later parent walk finds nothing — same rationale
as agent/deadline.py kill_process_tree) and sweeps any snapshotted survivor
outside the (now-dead) group with SIGKILL afterwards.
"""

import os
import signal
import subprocess
import sys
import textwrap
import time
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.platforms("linux")

from terminal_backends.local import LocalEnvironment


@pytest.fixture(autouse=True)
def _isolate_hermes_home(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    (tmp_path / "logs").mkdir(exist_ok=True)


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _wait_for_pid_exit(pid: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.1)
    return not _pid_alive(pid)


@pytest.mark.live_system_guard_bypass
def test_timeout_kill_reaps_setsid_grandchild(tmp_path):
    """A grandchild that setsid's out of the group must not survive the
    timeout kill path."""
    pytest.importorskip("psutil")

    pid_file = tmp_path / "grandchild.pid"
    script = textwrap.dedent(
        """
        import os, sys, time
        pid = os.fork()
        if pid == 0:
            os.setsid()  # escape the command's process group/session
            with open(sys.argv[1], "w") as f:
                f.write(str(os.getpid()))
            time.sleep(30)
            os._exit(0)
        time.sleep(30)
        """
    ).strip()

    env = LocalEnvironment(cwd=str(tmp_path))
    try:
        cmd = f"{sys.executable} -c {_sh_quote(script)} {_sh_quote(str(pid_file))}"
        result = env.execute(cmd, timeout=3)

        # The command must have hit the timeout/kill path.
        assert "timed out" in result.get("output", "").lower() or result.get(
            "returncode"
        ) not in (0,), f"expected timeout, got: {result!r}"

        # The grandchild wrote its pid before the kill.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not pid_file.exists():
            time.sleep(0.05)
        assert pid_file.exists(), "grandchild never wrote its pid file"
        grandchild_pid = int(pid_file.read_text().strip())

        assert _wait_for_pid_exit(grandchild_pid), (
            f"setsid grandchild {grandchild_pid} SURVIVED the timeout "
            f"group-kill — the #84967/#71148 orphan class (terminal flavor). "
            f"_kill_process must sweep snapshotted descendants outside the "
            f"group after the group-kill."
        )
    finally:
        # Belt and braces: never leak the sleeper into the test host.
        try:
            if pid_file.exists():
                os.kill(int(pid_file.read_text().strip()), signal.SIGKILL)
        except (OSError, ValueError):
            pass
        try:
            env.cleanup()
        except Exception:
            pass


def _sh_quote(s: str) -> str:
    import shlex

    return shlex.quote(s)


def test_kill_process_survives_psutil_snapshot_failure(monkeypatch):
    """A broken psutil snapshot must never break the kill path — the
    group-kill escalation still runs to completion."""
    psutil = pytest.importorskip("psutil")

    env = object.__new__(LocalEnvironment)
    proc = SimpleNamespace(
        pid=12345,
        _hermes_pgid=67890,
        poll=lambda: 0,
        wait=lambda timeout=None: 0,
        kill=lambda: None,
    )
    killpg_calls = []

    def fake_getpgid(_pid):
        return 67890

    def fake_killpg(pgid, sig):
        killpg_calls.append((pgid, sig))
        if sig == 0:
            raise ProcessLookupError  # group is gone after the first signal

    def boom(*_a, **_k):
        raise RuntimeError("psutil exploded")

    monkeypatch.setattr(os, "getpgid", fake_getpgid)
    monkeypatch.setattr(os, "killpg", fake_killpg)
    monkeypatch.setattr(psutil, "Process", boom)

    env._kill_process(proc)  # must not raise

    # SIGTERM was delivered to the group and the alive-probe ran: the
    # escalation path completed despite the snapshot failure.
    assert killpg_calls[0] == (67890, signal.SIGTERM)
    assert (67890, 0) in killpg_calls


def test_kill_process_never_killpgs_the_callers_own_group(monkeypatch):
    """A spawner that skipped ``setsid`` leaves the child in OUR process group (the Darwin
    gateway's posix_spawn shim, #107029): ``killpg`` there would SIGKILL the gateway itself.
    Teardown must go by PID and never signal the group."""
    psutil = pytest.importorskip("psutil")
    monkeypatch.setattr(psutil, "Process", lambda pid: SimpleNamespace(children=lambda **kwargs: []))

    env = object.__new__(LocalEnvironment)
    killed = []
    proc = SimpleNamespace(
        pid=12345,
        poll=lambda: 0,
        wait=lambda timeout=None: 0,
        kill=lambda: killed.append(12345),
    )
    killpg_calls = []

    monkeypatch.setattr(os, "getpgid", lambda _pid: 67890)
    monkeypatch.setattr(os, "getpgrp", lambda: 67890)
    monkeypatch.setattr(os, "killpg", lambda pgid, sig: killpg_calls.append((pgid, sig)))

    env._kill_process(proc)

    assert killpg_calls == []
    assert killed == [12345]


@pytest.mark.live_system_guard_bypass  # creates a disposable transient worker slice
def test_kill_process_stops_the_scope_it_owns(tmp_path, monkeypatch):
    """A cancelled gateway command must reap its whole cgroup, not just its group.

    The survivor here detached with ``setsid`` AND outlived the leader, so by the
    time the kill arrives there is no process group to signal and nothing left to
    snapshot. The transient scope recorded on the Popen is the only reap that
    reaches it, and only the scope this Popen owns may be stopped.
    """
    from gateway import systemd_scope
    from tests._fixtures import autonomous_slice as fixture

    fixture.require_user_bus()
    with fixture.disposable_boundary() as boundary:
        monkeypatch.setattr(
            systemd_scope, "_is_supervised_gateway_process", lambda: True,
        )
        monkeypatch.setattr(
            systemd_scope, "require_autonomous_boundary",
            lambda **_kwargs: {"aggregate": {"cgroup": boundary.aggregate_group}},
        )
        monkeypatch.setattr(systemd_scope, "live_contract", boundary.contract)

        pid_file = tmp_path / "detached.pid"
        script = textwrap.dedent(
            """
            import os, sys, time
            pid = os.fork()
            if pid == 0:
                os.setsid()  # escape the leader's process group
                with open(sys.argv[1], "w") as handle:
                    handle.write(str(os.getpid()))
                time.sleep(60)
                os._exit(0)
            os._exit(0)
            """
        ).strip()
        command = (
            f"{sys.executable} -c {_sh_quote(script)} {_sh_quote(str(pid_file))} "
            ">/dev/null 2>&1 & echo started"
        )
        env = LocalEnvironment(cwd=str(tmp_path))
        proc = None
        try:
            proc = env._run_bash(command)
            assert proc.wait(timeout=20) == 0, "the leader should exit immediately"

            scope_unit = getattr(proc, "_hermes_scope_unit", "")
            assert scope_unit.startswith("hermes-worker-local-"), scope_unit
            assert scope_unit.endswith(".scope"), scope_unit

            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not pid_file.exists():
                time.sleep(0.05)
            assert pid_file.exists(), "the detached survivor never wrote its pid"
            survivor = int(pid_file.read_text().strip())
            assert _pid_alive(survivor), "the survivor died before the kill"
            assert fixture.cgroup_of(survivor) == f"{boundary.workers_group}/{scope_unit}"

            env._kill_process(proc)
            assert _wait_for_pid_exit(survivor), (
                f"detached survivor {survivor} outlived the owned-scope reap; "
                "_kill_process must stop the scope recorded on the Popen"
            )
        finally:
            try:
                if pid_file.exists():
                    os.kill(int(pid_file.read_text().strip()), signal.SIGKILL)
            except (OSError, ValueError):
                pass
            try:
                env.cleanup()
            except Exception:
                pass


class TestReapUntrackedGroupGuard:
    """ProcessRegistry._reap_untracked terminates through _terminate_host_pid,
    which revalidates the kernel start time captured at spawn before signalling.
    pgid == pid only proves group leadership, not identity: a reaped child can
    be recycled onto an unrelated process that leads its own group, and the old
    raw killpg arm would have tree-killed the stranger."""

    def test_termination_delegates_with_recorded_identity(self, monkeypatch):
        """The shared terminate path receives the pid AND the start time
        recorded at spawn; no group primitive is consulted or signalled."""
        from unittest.mock import MagicMock

        from terminal_backends.process_registry import ProcessRegistry

        reg = ProcessRegistry()
        proc = MagicMock()
        proc.pid = 999
        session = SimpleNamespace(systemd_unit="", _owned_pgid=None, host_start_time=4242)
        calls, forbidden = [], []
        monkeypatch.setattr(
            ProcessRegistry, "_terminate_host_pid",
            classmethod(
                lambda cls, pid, expected_start=None: calls.append((pid, expected_start))))
        monkeypatch.setattr(os, "getpgid", lambda pid: forbidden.append(("getpgid", pid)))
        monkeypatch.setattr(os, "killpg", lambda pgid, sig: forbidden.append(("killpg", pgid)))

        reg._reap_untracked(session, proc)

        assert calls == [(999, 4242)]
        assert forbidden == []

    def test_group_leader_child_is_reaped(self, monkeypatch):
        """Control: a real start_new_session child whose recorded start time
        still matches is terminated."""
        from terminal_backends.process_registry import ProcessRegistry

        monkeypatch.setattr(ProcessRegistry, "_daemon_term_grace_seconds",
                            staticmethod(lambda: 0.5))
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True)
        try:
            real_start = ProcessRegistry._safe_host_start_time(proc.pid)
            assert real_start is not None, "no /proc start time on this platform?"
            session = SimpleNamespace(systemd_unit="", _owned_pgid=None, host_start_time=real_start)

            ProcessRegistry()._reap_untracked(session, proc)

            assert proc.poll() is not None, "matching-identity child must be reaped"
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()

    def test_same_pid_new_start_time_group_leader_survives(self, monkeypatch):
        """Regression: a group leader whose recorded start time does not match
        (the recycled-PID shape: same numeric pid, different process) must NOT
        be signalled, even though getpgid(pid) == pid authorized the old arm."""
        from terminal_backends.process_registry import ProcessRegistry

        monkeypatch.setattr(ProcessRegistry, "_daemon_term_grace_seconds",
                            staticmethod(lambda: 0.5))
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True)
        try:
            real_start = ProcessRegistry._safe_host_start_time(proc.pid)
            assert real_start is not None, "no /proc start time on this platform?"
            assert os.getpgid(proc.pid) == proc.pid  # leads its group: old arm fired here
            session = SimpleNamespace(systemd_unit="", _owned_pgid=None, host_start_time=real_start + 1)
            # A stub Popen keeps the wait tail from parking 5s on the still-live child.
            stub = SimpleNamespace(pid=proc.pid, wait=lambda timeout=None: None)

            ProcessRegistry()._reap_untracked(session, stub)

            assert not _wait_for_pid_exit(proc.pid, timeout=0.5)
            assert proc.poll() is None
        finally:
            proc.kill()
            proc.wait()


@pytest.mark.parametrize("available", [True, False])
def test_top_level_long_lived_process_requires_its_worker_scope(monkeypatch, tmp_path, available):
    from unittest.mock import Mock

    from gateway import systemd_scope as registry
    from terminal_backends import local

    env = object.__new__(LocalEnvironment)
    env.env, env.cwd = {}, str(tmp_path)
    spawn = Mock(return_value=SimpleNamespace(pid=12345))
    monkeypatch.setattr("hermes_cli.process_identity.spawn_owned", spawn)
    monkeypatch.setattr("gateway.status.get_process_start_time", lambda pid: 4242)
    monkeypatch.setattr(local, "_make_run_env", dict)
    monkeypatch.setattr(registry, "_is_supervised_gateway_process", lambda: True)
    admit = Mock()
    monkeypatch.setattr(registry, "require_autonomous_boundary", admit)
    monkeypatch.setattr(registry, "_systemd_run_user_scope_available", lambda: available)
    monkeypatch.setattr(local.shutil, "which", lambda name: "/fixture/systemd-run")
    monkeypatch.setattr(registry, "_worker_memory_max_bytes", lambda: 64 << 20)
    monkeypatch.setattr(registry, "systemd_user_bus_env", lambda env: {**env, "DBUS_SESSION_BUS_ADDRESS": "fixture"})

    if not available:
        with pytest.raises(registry.AutonomousResourceUnavailable):
            env._spawn_long_lived(["fixture-service"], {})
        spawn.assert_not_called()
    else:
        proc = env._spawn_long_lived(["fixture-service"], {})
        argv = spawn.call_args.args[0]
        assert "--slice=autonomous-workers.slice" in argv
        assert argv[-2:] == ["--", "fixture-service"]
        assert proc._hermes_scope_unit == argv[argv.index("--unit") + 1] + ".scope"
        assert spawn.call_args.kwargs["env"]["DBUS_SESSION_BUS_ADDRESS"] == "fixture"
    admit.assert_called_once_with()


def test_yield_to_background_keeps_the_foreground_scope(monkeypatch, tmp_path):
    from terminal_backends.process_registry import ProcessRegistry

    registry = ProcessRegistry()
    monkeypatch.setattr(registry, "_track_started", lambda *args: None)
    monkeypatch.setattr(registry, "_safe_host_start_time", lambda pid: 4242)
    proc = SimpleNamespace(pid=12345, _hermes_scope_unit="hermes-worker-fixture.scope")
    session = registry.adopt_local(proc, command="fixture", cwd=str(tmp_path))
    assert session.systemd_unit == proc._hermes_scope_unit


def test_hard_exit_signals_the_scope_without_waiting_on_systemd(monkeypatch):
    from unittest.mock import Mock

    from gateway import systemd_scope as registry
    from terminal_backends import local

    spawn = Mock()
    monkeypatch.setattr(subprocess, "Popen", spawn)
    monkeypatch.setattr(registry, "_stop_systemd_unit", lambda *args: pytest.fail("blocking scope stop"))
    monkeypatch.setattr(registry, "systemd_user_bus_env", lambda: {})
    monkeypatch.setattr(local.shutil, "which", lambda name: "/fixture/systemctl")
    monkeypatch.setattr(os, "getpgrp", lambda: 10)
    killpg = Mock()
    monkeypatch.setattr(os, "killpg", killpg)
    proc = SimpleNamespace(pid=20, _hermes_pgid=20, _hermes_scope_unit="hermes-worker-fixture.scope", kill=Mock())

    object.__new__(LocalEnvironment)._force_kill_process(proc)

    assert spawn.call_args.args[0] == ["/fixture/systemctl", "--user", "--no-block", "kill", "--signal=SIGKILL", proc._hermes_scope_unit]
    spawn.return_value.wait.assert_not_called()
    spawn.return_value.communicate.assert_not_called()
    killpg.assert_called_once_with(proc.pid, signal.SIGKILL)  # windows-footgun: ok — entire module is Linux-only


@pytest.mark.parametrize("method", ["_kill_process", "_force_kill_process"])
def test_recycled_leaders_tree_is_never_signalled(monkeypatch, method):
    from unittest.mock import Mock

    psutil = pytest.importorskip("psutil")
    monkeypatch.setattr("gateway.status.get_process_start_time", lambda pid: 100000)
    monkeypatch.setattr(os, "getpgid", lambda pid: pid)
    monkeypatch.setattr(os, "killpg", lambda *args: pytest.fail("recycled group signalled"))
    probe = Mock()
    monkeypatch.setattr(psutil, "Process", probe)
    proc = SimpleNamespace(pid=12345, _hermes_pgid=12345, _hermes_pgid_start=4242, kill=Mock())
    getattr(object.__new__(LocalEnvironment), method)(proc)
    probe.assert_not_called()
    proc.kill.assert_not_called()
