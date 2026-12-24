"""Real gateway with synthetic cgroup placement and optional fixture-only observation barriers."""
import json
import os
from pathlib import Path
import runpy
import sys

from tests.tools.test_autonomous_resources import Host, GATEWAY_GROUP, WORKERS
from tools import autonomous_resources as resources
from gateway import systemd_scope
from hermes_cli import kanban_worker_runtime as worker_runtime

root = Path(os.environ['HERMES_HOME']) / 'synthetic-kernel'
host = Host(root)
host.add_process(os.getpid(), GATEWAY_GROUP)
resources._live_snapshot = lambda contract: host.snapshot()
workers_root = host.root / WORKERS.lstrip('/')
worker_runtime.CGROUP_ROOT = host.root


def activation(unit):
    if Path(unit).name != unit:
        return None
    try:
        return int((workers_root / unit / 'fixture-created').stat().st_mtime)
    except FileNotFoundError:
        return None


def stop_scope(unit):
    # Model collection of an exited fixture scope only. Never signal a PID or contact systemd.
    if activation(unit) is None:
        return False
    scope = workers_root / unit
    if any(worker_runtime._pid_alive(int(pid)) for pid in (scope / 'cgroup.procs').read_text().split()):
        return False
    for name in ('fixture-created', 'cgroup.procs', 'cgroup.events'):
        (scope / name).unlink()
    scope.rmdir()
    return True


def private_bus_env(base_env=None):
    # The scoped child's clean environment lacks XDG_RUNTIME_DIR. Do not rediscover a host bus.
    return dict(os.environ if base_env is None else base_env) | {
        key: os.environ[key] for key in ('XDG_RUNTIME_DIR', 'DBUS_SESSION_BUS_ADDRESS', 'DBUS_SYSTEM_BUS_ADDRESS')}


worker_runtime._scope_activation_epoch = activation
systemd_scope._stop_systemd_unit = stop_scope
systemd_scope.systemd_user_bus_env = private_bus_env


def place(command, *, unit_suffix):
    unit = f'hermes-worker-{unit_suffix}.scope'
    group = WORKERS + '/' + unit
    scope = host.add_scope(group, None)
    (scope / 'fixture-created').touch(exist_ok=False)
    # Model systemd placing this child before exec. PID, birth, ancestry, executable,
    # stdio, manifest, grant, adoption socket and all SQLite writes remain real.
    wrapper = '''import os, sys
from pathlib import Path
proc, scope, group = sys.argv[1:4]
pid = str(os.getpid())
entry = Path(proc) / pid
entry.mkdir()
(entry / 'cgroup').write_text('0::' + group + '\\n')
(Path(scope) / 'cgroup.procs').write_text(pid + '\\n')
(Path(scope) / 'cgroup.events').write_text('populated 1\\nfrozen 0\\n')
os.execv(sys.argv[4], sys.argv[4:])'''
    return [sys.executable, '-I', '-S', '-c', wrapper, str(host.proc), str(scope), group, *command], unit


systemd_scope.autonomous_worker_scope_argv = place


def observe_tick(home, mode):
    if mode == 'unserved':
        from tests.gateway.fixtures.kanban_owner_probe import watch_worker_spawns
        watch_worker_spawns(home)
    from hermes_cli import kanban_db_dispatch as dispatch
    original = dispatch.dispatch_once

    def tick(*args, **kwargs):
        result = original(*args, **kwargs)
        observed = {'unserved': result.respawn_guarded, 'restart': result.crashed, 'owner-loss': result.auto_blocked}[mode]
        if kwargs.get('board') == 'owned' and observed:
            assert not result.spawned
            marker = home / ('held.json' if mode == 'unserved' else 'recovered-tick.json')
            temporary = marker.with_suffix('.tmp')
            temporary.write_text(json.dumps(observed))
            temporary.replace(marker)
        return result

    dispatch.dispatch_once = tick


if os.environ.get('KANBAN_PROBE_MODE') == 'pregrant-stop':
    from tests.gateway.fixtures.kanban_pregrant import observe_preparation
    from tests.waiting import wait_until
    observe_preparation(root.parent, wait_until)
elif os.environ.get('KANBAN_PROBE_MODE') in ('unserved', 'owner-loss', 'restart'):
    observe_tick(root.parent, os.environ['KANBAN_PROBE_MODE'])
runpy.run_module('gateway.run', run_name='__main__')
