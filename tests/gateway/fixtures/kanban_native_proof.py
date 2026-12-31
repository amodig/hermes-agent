"""Private implementation of --native-dispatcher. No command, receipt, or contract overrides."""
from contextlib import contextmanager
from functools import partial
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import runpy
import select
import stat
import subprocess
import sys
import threading
from types import ModuleType, SimpleNamespace


FIXTURES = Path(__file__).resolve().parent
UNIT = 'hermes-gateway-lifecycle-proof.service'


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def require_absent(path):
    try:
        path.lstat()  # A dangling link, unreadable directory, or special file is not absence.
    except FileNotFoundError:
        return
    raise RuntimeError(f'unexpected native startup input: {path}')


def no_ambient_inputs(root):
    for path in (root / '.env', Path('/etc/hermes')):
        require_absent(path)


def clean_launch(root):
    """Bootstrap always checks recovery, even when automatic installs are forbidden."""
    from hermes_cli import _early_recovery as recovery
    from hermes_cli.venv_sync import completion_pending_path
    from pm.environments import install_state_dir
    require(os.environ.get('HERMES_DISABLE_LAZY_INSTALLS') == '1', 'native launch must refuse on-demand installs')
    state = install_state_dir(root)
    for path in (recovery.interrupted_pull_marker(root), root / recovery.ZIP_SWAP_JOURNAL,
                 root / '.update-incomplete', root / '.lazy-refresh-incomplete', state / '.repair-incomplete',
                 state / 'publication.json', completion_pending_path(root)):
        require_absent(path)
    require(not recovery._missing_environment(root), 'selected install requires dependency recovery')


def private_interpreter(root):
    from pm.environments import committed_venv, site_packages, venv_python
    clean_launch(root)
    prefix = Path(sys.prefix).resolve()
    selected = committed_venv(root)
    # A fresh profile has no PM facts. Bootstrap keeps a venv's own packages in that case.
    require((selected is None or selected.resolve() == prefix) and Path(sys.executable) == venv_python(prefix)
            and site_packages(prefix).resolve() in {Path(p).resolve() for p in sys.path},
            'private launch would select another dependency environment')


def private_startup(root, home):
    no_ambient_inputs(root)
    private_interpreter(root)
    from hermes_cli._startup_fast import project_root_str
    from hermes_cli.gateway_startup_inputs import startup_input_paths
    from hermes_cli.kanban_db import kanban_home, kanban_db_path
    from hermes_cli.managed_scope import get_managed_dir
    from hermes_constants import get_process_hermes_home
    allowed_pins = {'HERMES_KANBAN_HOME', 'HERMES_KANBAN_CRASH_GRACE_SECONDS'}
    require(not any(k.startswith('HERMES_KANBAN_') and k not in allowed_pins for k in os.environ),
            'unexpected native Kanban environment pin')
    require(root == Path(project_root_str()) and get_managed_dir() is None
            and get_process_hermes_home().resolve() == kanban_home().resolve() == home
            and kanban_db_path(board='owned').resolve() == home / 'kanban/boards/owned/kanban.db',
            'native startup would use a foreign project, managed layer, profile or board')
    owner = home / 'profiles' / 'implementer'
    allowed = {home / 'config.yaml', owner / 'config.yaml'}
    for path in startup_input_paths(home, root / '.env', [owner]):
        if path in allowed:
            require(path == path.resolve(strict=True) and path.is_file(), 'unexpected private profile config')
        else:
            require_absent(path)


class NativePeer(BaseHTTPRequestHandler):
    # HTTPServer serves synchronously. Count before method, headers or body parsing;
    # the peer implements no model endpoint and records no request contents.
    timeout = 2

    def handle_one_request(self):
        if self.rfile.peek(1):
            self.server.requests.append(1)
        super().handle_one_request()

    def parse_request(self):
        parsed = super().parse_request()
        if parsed:
            category = {
                ("GET", "/v1/models"): "catalog",
                ("POST", "/v1/chat/completions"): "completion",
                ("POST", "/v1/responses"): "responses",
            }.get((self.command, self.path.partition("?")[0]), "other")
            counts = self.server.__dict__.setdefault("request_categories", {})
            counts[category] = counts.get(category, 0) + 1
        return parsed

    def log_message(self, *args):
        pass


def observe_grants(home, original):
    log = home / 'grant-writes'
    log.touch(mode=0o600, exist_ok=False)

    def write(fd, frame):
        # Record entry, not success: a partial write or exception is still an attempt.
        try:
            info = os.fstat(fd)
            identity = f'{info.st_dev} {info.st_ino}'
        except OSError:
            identity = 'invalid descriptor'
        with log.open('a') as out:
            print(identity, file=out)
        return original(fd, frame)

    return write


def final_counts(home, peer, kernel):
    require(not select.select([peer], [], [], 0)[0], 'unobserved model connection at teardown')
    attempts = (home / 'grant-writes').read_text().splitlines()
    pipe = ' '.join(map(str, kernel['grant_pipe']))
    require(all(line == pipe for line in attempts), 'grant write to an unrecognized executor pipe')
    require(not attempts and not peer.requests, 'unexpected grant write or model HTTP request')
    return dict(grant_write_attempts=len(attempts), model_http_requests=len(peer.requests), no_model_requests=True)


def armed_guest():
    # /run is boot-local. An ordinary installation (including a VM) has no authorization.
    marker = Path('/run/hermes-kanban-native-proof')
    info = marker.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == 0 and not info.st_mode & 0o022,
            'missing root-owned guest qualification authorization')
    machine = Path('/etc/machine-id').read_text().strip()
    require(len(machine) == 32 and marker.read_text().split() == [machine, str(os.getuid())],
            'guest qualification authorization does not name this machine and user manager')
    subprocess.run(['/usr/bin/systemd-detect-virt', '--vm', '--quiet'], check=True, timeout=5, env={'PATH': os.defpath})


def maintenance_binding(root):
    """Bind the witness to this boot and the same fleet hold across the restart."""
    import pwd

    uid = os.getuid()
    fleet = Path(pwd.getpwuid(uid).pw_dir) / '.hermes'
    require(uid != 0 and fleet.resolve(strict=True) == fleet and root == fleet / 'hermes-agent',
            'maintenance qualification requires the canonical user installation')
    stop = (fleet / 'ESTOP').lstat()
    require(stat.S_ISREG(stop.st_mode) and stop.st_uid == uid and not stop.st_mode & 0o022,
            'maintenance qualification requires a private fleet ESTOP file')
    return {'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
            'estop': [stop.st_dev, stop.st_ino, stop.st_ctime_ns]}


def root_owned_marker(marker, info):
    if info.st_uid == 0:
        return True
    # PrivateNetwork in a user unit maps only our UID. Check the same inode outside that mapping.
    uid = str(os.getuid())
    if Path('/proc/self/uid_map').read_text().split() != [uid, uid, '1']:
        return False
    owner = subprocess.run(
        ['/usr/bin/systemd-run', '--user', '--pipe', '--wait', '--collect', '--quiet', '--expand-environment=no',
         '-p', 'RuntimeMaxSec=5', '/usr/bin/env', '-i', '/usr/bin/stat', '-c', '%u:%d:%i', str(marker)],
        check=True, capture_output=True, text=True, timeout=10)
    return owner.stdout.strip() == f'0:{info.st_dev}:{info.st_ino}'


def armed_maintenance(root):
    binding = maintenance_binding(root)
    marker = Path('/run/hermes-kanban-maintenance-proof')
    info = marker.lstat()
    require(stat.S_ISREG(info.st_mode) and not info.st_mode & 0o022 and root_owned_marker(marker, info),
            'missing root-owned maintenance qualification authorization')
    require(marker.read_text().splitlines() == [binding['boot_id'], str(os.getuid()), str(root)],
            'maintenance authorization does not name this boot, user and installation')
    after = marker.lstat()
    require(os.path.samestat(info, after) and info.st_ctime_ns == after.st_ctime_ns,
            'maintenance authorization changed during verification')
    return binding


def require_proof_network(pid='self'):
    namespace = os.environ.get('HERMES_PROOF_NETNS')
    if namespace:
        require(os.readlink(f'/proc/{pid}/ns/net') == namespace,
                'proof process does not share the observed offline network namespace')


@contextmanager
def watch_offline(root):
    import fcntl
    import struct
    import socket

    # Subscribe before checking link state. Any link change or overflow makes
    # the proof unusable, even if the interface is down again by teardown.
    with socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, socket.NETLINK_ROUTE) as events:
        events.bind((0, 1))  # RTMGRP_LINK
        binding = armed_maintenance(root)
        names = {name for _, name in socket.if_nameindex()}
        require('lo' in names, 'maintenance qualification cannot enumerate the offline network')
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as links:
            for name in names - {'lo'}:
                # SIOCGIFFLAGS reads ifreq flags in the caller's network namespace.
                data = fcntl.ioctl(links, 0x8913, struct.pack('256s', os.fsencode(name)))
                require(not struct.unpack_from('H', data, 16)[0] & 1,
                        'maintenance qualification requires all non-loopback interfaces down')
        def finish():
            if armed_maintenance(root) != binding:
                raise RuntimeError('maintenance boot or fleet ESTOP changed during native qualification')
            try:
                events.recv(1, socket.MSG_DONTWAIT)
            except BlockingIOError:
                return binding
            raise RuntimeError('network link changed during maintenance qualification')

        yield finish


def listed_units():
    result = subprocess.run(['/usr/bin/systemctl', '--user', 'list-units', '--all', '--plain', '--no-legend',
                             'hermes-gateway*.service', 'hermes-worker-*.scope'],
                            capture_output=True, text=True, check=True, timeout=10)
    units = []
    for line in filter(str.strip, result.stdout.splitlines()):
        unit, *state = line.split()
        if (os.environ.get('HERMES_PROOF_NETNS')
                and unit in {'hermes-gateway.service', 'hermes-gateway-cto.service'}
                and state[:3] == ['loaded', 'inactive', 'dead']):
            details = subprocess.run(
                ['/usr/bin/systemctl', '--user', 'show', '--all', '-p', 'ActiveState', '-p', 'SubState',
                 '-p', 'MainPID', '-p', 'ControlPID', '-p', 'ControlGroup', unit],
                capture_output=True, text=True, check=True, timeout=10,
            )
            fields = dict(line.split('=', 1) for line in details.stdout.splitlines())
            if fields == {
                'ActiveState': 'inactive', 'SubState': 'dead', 'MainPID': '0', 'ControlPID': '0', 'ControlGroup': '',
            }:
                continue
        units.append(unit)
    return units


def exclusive(*, inside=False):
    from tools import autonomous_resources as resources
    units = [UNIT] if inside else []
    require(listed_units() == units, 'user manager already has a gateway or worker unit')
    report = resources.check_autonomous_boundary(pid=os.getpid() if inside else None)
    require([g['unit'] for g in report['gateways']] == units and not report['worker_scopes'],
            'gateway or worker cgroup already occupied')
    tree = resources.CGROUP_ROOT / report['manager'].lstrip('/')
    maintenance = bool(os.environ.get('HERMES_PROOF_NETNS'))
    own = resources.CGROUP_ROOT / report['gateways'][0]['cgroup'].lstrip('/') if inside else None

    def unreadable(exc):
        raise exc  # An unreadable subtree is not evidence of absence.

    for parent, directories, _ in os.walk(tree, onerror=unreadable):
        for name in directories:
            require(not (name.startswith('hermes-worker-') and name.endswith('.scope')),
                    'worker scope has not been collected')
            if maintenance and name.startswith('hermes-gateway') and name.endswith('.service'):
                require(Path(parent) / name == own, 'gateway cgroup has not been collected')
    if inside:
        require(report['gateways'][0]['main_pid'] == os.getpid(), 'observer is not the gateway MainPID')
    return report


def placement(pid, gateway_pid, task_id, run_id):
    from tools import autonomous_resources as resources
    report = resources.check_autonomous_worker(pid)
    scope = f"{report['workers']['cgroup']}/hermes-worker-kanban-{task_id}-run-{run_id}.scope"
    gateway = {'unit': UNIT, 'main_pid': gateway_pid, 'cgroup': f"{report['aggregate']['cgroup']}/{UNIT}"}
    require(report['gateways'] == [gateway] and report['worker_scopes'] == [scope]
            and report['worker_cgroup'] == scope and report['worker_pid'] == pid,
            'foreign gateway, worker PID or task/run scope')
    for group, member in ((gateway['cgroup'], gateway_pid), (scope, pid)):
        require_proof_network(member)
        require(resources.process_cgroup(resources.PROC_ROOT, member) == group
                and str(member) in (resources.CGROUP_ROOT / group.lstrip('/') / 'cgroup.procs').read_text().split(),
                'PID is not a kernel member of the claimed cgroup')
    return {'gateway': gateway, 'executor_pid': pid, 'worker_cgroup': scope, 'task_id': task_id, 'run_id': run_id}


def gateway():
    # stdin is a pipe owned by this invocation, not the user manager. EOF also works
    # if the controller dies during startup. Never send a stop to a unit or PID by name.
    def exit_on_eof():
        os.read(0, 1)
        os._exit(0)

    threading.Thread(target=exit_on_eof, daemon=True).start()
    root = Path.cwd()
    home = Path(os.environ['HERMES_HOME'])
    require_proof_network()
    private_startup(root, home)
    exclusive(inside=True)
    from gateway import session_kanban_dispatch as handoff
    from hermes_cli.kanban_runtime import runtime_identity
    from hermes_cli import kanban_worker_runtime
    kanban_worker_runtime._write_worker_grant = observe_grants(home, kanban_worker_runtime._write_worker_grant)
    require(Path(handoff.__file__).resolve().is_relative_to(root) and runtime_identity().module_root == str(root),
            'gateway did not import the selected installation')
    before_launch = handoff.launch_dispatch_executor
    before_reserve = handoff.reserve_dispatch_executor
    claim = None

    def launch(attempt, conn, **kwargs):
        nonlocal claim
        context = json.loads(attempt.policy.kanban_json)
        require(Path(context['db']).resolve(strict=True) == home / 'kanban/boards/owned/kanban.db', 'not the private board')
        exclusive(inside=True)
        attempt.check_claim(conn, context)
        claim = (context['task_id'], context['run_id'], context['claim_lock'], attempt.attempt_id)
        require(conn.execute("SELECT count(*) FROM task_events WHERE task_id=? AND run_id=? AND kind='claimed'",
                             claim[:2]).fetchone()[0] == 1, 'no persisted claim before executor launch')
        return before_launch(attempt, conn, **kwargs)

    def reserve(attempt, conn, *, admission_id, process, hello):
        context = json.loads(attempt.policy.kanban_json)
        require(claim == (context['task_id'], context['run_id'], context['claim_lock'], attempt.attempt_id)
                and hello['phase'] == 'pre_import' and hello['ready'] is True and hello['pid'] == process.pid
                and hello['preparation_id'] == attempt.attempt_id, 'pre-import hello does not belong to this claim')
        row = placement(process.pid, os.getpid(), *claim[:2])
        writer = os.fstat(process.stdin.fileno())
        reader = Path(f'/proc/{process.pid}/fd/0').stat()
        require(stat.S_ISFIFO(writer.st_mode) and os.path.samestat(reader, writer),
                'grant writer is not bound to the pre-import executor stdin')
        pipe = [writer.st_dev, writer.st_ino]
        require(attempt.execution_intent is not None, 'no guarded execution intent for the claimed task')
        with (home / 'native-hello.json').open('x') as out:
            json.dump(dict(kernel=row, claim=list(claim), identity=hello['runtime_identity'],
                           phase=hello['phase'], grant_pipe=pipe, policy_plugin=attempt.execution_intent.policy_plugin), out)
        return before_reserve(attempt, conn, admission_id=admission_id, process=process, hello=hello)

    handoff.launch_dispatch_executor = launch
    handoff.reserve_dispatch_executor = reserve
    # Load only the observation barrier; never load the synthetic daemon or a second checkout on sys.path.
    wait = runpy.run_path(str(FIXTURES.parents[1] / 'waiting.py'))['wait_until']
    runpy.run_path(str(FIXTURES / 'kanban_pregrant.py'))['observe_preparation'](home, wait)
    runpy.run_module('gateway.run', run_name='__main__')


def require_collection(tree, service):
    from tests.waiting import wait_until
    from tools.autonomous_resources import AUTONOMOUS_WORKERS_SLICE, WORKER_SCOPE_PREFIX, WORKER_SCOPE_SUFFIX
    workers = service.parent / AUTONOMOUS_WORKERS_SLICE

    def collected():
        # pathlib's recursive glob can suppress scan errors. Directly enumerate
        # both required parents: an unreadable sibling slice is not evidence of absence.
        return (not listed_units() and service.name not in os.listdir(service.parent)
                and not any(name.startswith(WORKER_SCOPE_PREFIX) and name.endswith(WORKER_SCOPE_SUFFIX)
                            for name in os.listdir(workers)) and not any(tree.rglob('hermes-worker-*.scope')))

    wait_until(collected,
               timeout=20, interval=.2, what='residual gateway unit/cgroup or worker scope after native proof')
    exclusive()


def external_collection(group):
    """Fresh, read-only observer outside the controller's process group and service."""
    from tools import autonomous_resources as resources
    expose_drivers()
    from tests.waiting import wait_until

    def controller_gone():
        if group:
            try:
                os.killpg(group, 0)  # existence only: never signal the client, gateway or workers
            except ProcessLookupError:
                pass
            else:
                return False
        return not listed_units()

    wait_until(controller_gone, timeout=25, interval=.2, what='controller group and transient units to retire')
    report = resources.check_autonomous_boundary(pid=None)
    tree = resources.CGROUP_ROOT / report['manager'].lstrip('/')
    service = resources.CGROUP_ROOT / report['aggregate']['cgroup'].lstrip('/') / UNIT
    require(tree.is_dir() and service.is_relative_to(tree), 'cannot identify the native manager cgroup')
    require_collection(tree, service)


@contextmanager
def owned_service(command, root, log, tree, service):
    proc = subprocess.Popen(command, cwd=root, stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT)
    try:
        yield proc
    finally:
        try:
            proc.stdin.close()
            if proc.wait(timeout=25) != 0:
                with Path(log.name).open('rb') as failed:
                    failed.seek(max(0, os.fstat(failed.fileno()).st_size - 2000))
                    raise RuntimeError('transient gateway failed: ' + failed.read().decode(errors='replace'))
        finally:
            # Also check a failed launch or proof; never stop a scope to make this pass.
            require_collection(tree, service)


def service_python(env):
    # Forward neither the manager environment nor the operator's shell to the gateway.
    keys = ('HOME', 'PATH', 'TMPDIR', 'PYTHONPATH', 'PYTHONDONTWRITEBYTECODE', 'HERMES_HOME', 'HERMES_KANBAN_HOME',
            'OPENAI_API_KEY', 'OPENAI_BASE_URL', 'XDG_RUNTIME_DIR', 'DBUS_SESSION_BUS_ADDRESS')
    enter = []
    if 'HERMES_PROOF_NETNS' in env:
        require(env['HERMES_PROOF_NETNS'] == os.readlink('/proc/self/ns/net'),
                'gateway must use the observed controller network')
        # A transient service starts in the manager's network, not the controller's.
        enter = ['/bin/sh', '-ec',
                 'if [ "$(/usr/bin/readlink /proc/self/ns/net)" = "$HERMES_PROOF_NETNS" ]; then exec "$@"; fi; '
                 'exec /usr/bin/nsenter --target "$0" --user --net --preserve-credentials --no-fork -- "$@"',
                 str(os.getpid())]
        keys += ('HERMES_PROOF_NETNS',)
    return ['/usr/bin/env', '-i', *(f'{k}={env[k]}' for k in keys), 'HERMES_DISABLE_LAZY_INSTALLS=1',
            *enter, sys.executable, '-I', '-B']


@contextmanager
def daemon(root, home, env, **_):
    from tests.gateway.fixtures.local_recovery_probe import control, seed_offline_models_dev
    from tests.waiting import wait_until
    from tools import autonomous_resources as resources
    from gateway.control_socket import resolve_server_socket_path
    require(resolve_server_socket_path(home)[1] is None, 'use a shorter private TMPDIR for the control socket')
    private_startup(root, home)
    report = exclusive()
    tree = resources.CGROUP_ROOT / report['manager'].lstrip('/')
    service = resources.CGROUP_ROOT / report['aggregate']['cgroup'].lstrip('/') / UNIT
    seed_offline_models_dev(home)
    command = ['/usr/bin/systemd-run', '--user', '--wait', '--pipe', '--collect', '--quiet', '--same-dir',
               '--service-type=exec', '--expand-environment=no', '--unit', UNIT, '--slice', resources.AUTONOMOUS_SLICE,
               '-p', 'RuntimeMaxSec=480', '-p', 'TimeoutStopSec=10', '-p', f'OOMPolicy={resources.GATEWAY_OOMPOLICY}']
    for name, value in resources.GATEWAY_LIMITS.items():
        command.extend(['-p', f'{name}={value}'])
    command.extend(['--', *service_python(env),
                    '-c', "import runpy,sys; p=sys.argv.pop(); sys.path.insert(0,sys.argv.pop()); runpy.run_path(p)['gateway']()",
                    str(root), str(FIXTURES / 'kanban_native_proof.py')])
    with (home / 'first.log').open('w+') as log:
        with owned_service(command, root, log, tree, service) as proc:
            def ready():
                require(proc.poll() is None, 'transient gateway exited before readiness: ' + str(proc.returncode))
                try:
                    desc = control(home, 'identify')
                except (OSError, ValueError):
                    return None
                return desc if desc.get('state') == 'ready' else None

            desc = wait_until(ready, timeout=120, interval=.1, what='private native gateway readiness')
            report = resources.check_autonomous_boundary(pid=None)
            (owner,) = report['gateways']
            require(owner['unit'] == UNIT and desc['pid'] == owner['main_pid'] and desc['hermes_home'] == str(home),
                    'private control socket does not belong to the transient gateway')
            yield SimpleNamespace(pid=owner['main_pid'], poll=proc.poll), desc


def reserved(home, gateway_pid, active, prepared, reservation, desc, *, guard):
    from hermes_cli.kanban_runtime import process_start_time
    from hermes_cli.kanban_runtime_generation import generation_manifest
    from pm.environments import site_packages
    row = json.loads((home / 'native-hello.json').read_text())
    current = placement(prepared['pid'], gateway_pid, active.id, active.current_run_id)
    lease = Path(f"/proc/{prepared['pid']}/cwd").resolve(strict=True)
    require(lease.is_relative_to(home.parent), 'sealed worker cwd outside private proof tree')
    manifest = generation_manifest(lease)  # the production reservation has just verified its digest
    deps = str(site_packages(Path(sys.prefix)).resolve(strict=True))
    require(manifest['paths'].get(deps) in manifest['imports'] and manifest['paths'][str(Path.cwd())] == 'source'
            and all(manifest['identity'][k] == row['identity'][k] for k in ('generation', 'dependency_fingerprint')),
            'worker did not seal the selected install and committed dependency environment')
    plugins = Path(reservation['profile_id']) / 'plugins'
    sealed = lease / manifest['paths'][str(plugins)] / 'cto-consequence-guard'
    require(row['policy_plugin'] == {
        'id': 'cto-consequence-guard', 'module_sha256': sha256(guard['__init__.py']).hexdigest(),
        'manifest_sha256': sha256(guard['plugin.yaml']).hexdigest(),
    } and all(
        (sealed / name).resolve(strict=True).is_relative_to(lease)
        and (sealed / name).read_bytes() == data == (plugins / 'cto-consequence-guard' / name).read_bytes()
        for name, data in guard.items()), 'reserved executor did not bind and seal the frozen consequence guard')
    require(current == row['kernel'] and row['phase'] == 'pre_import'
            and row['claim'] == [active.id, active.current_run_id, active.claim_lock, prepared['attempt_id']]
            and prepared['runtime_identity'] == row['identity'] == reservation['runtime_identity']
            and row['identity']['pid'] == prepared['pid'] and row['identity']['start_time'] == process_start_time(prepared['pid'])
            and desc['runtime_identity']['pid'] == gateway_pid
            and desc['runtime_identity']['start_time'] == process_start_time(gateway_pid)
            and all(desc['runtime_identity'][k] == row['identity'][k]
                    for k in ('protocol', 'code_sha', 'fingerprint', 'module_root', 'version')),
            'kernel witness does not match the reserved claim and gateway')
    import sqlite3
    with sqlite3.connect(f'file:{Path(reservation["profile_id"]) / "state.db"}?mode=ro', uri=True) as transcript:
        require_clean_transcript(transcript, reservation['session_id'])
    return dict(current, attempt_id=prepared['attempt_id'], execution_id=reservation['execution_id'],
                gateway_start_time=desc['runtime_identity']['start_time'], instance_id=desc['instance_id'],
                grant_pipe=row['grant_pipe'], policy_plugin=row['policy_plugin'], pre_stop_clean=True)


def require_same_gateway(kernel, desc, gateways, birth):
    owner = kernel['gateway']
    identity = desc['runtime_identity']
    require(gateways == [owner] and desc['state'] == 'ready' and desc['pid'] == identity['pid'] == owner['main_pid']
            and birth == identity['start_time'] == kernel['gateway_start_time']
            and desc['instance_id'] == kernel['instance_id'], 'post-Stop control belongs to a different gateway')


def require_clean_transcript(store, session_id):
    """Before Stop the turn has no reply or tool row: the executor never ran."""
    require(store.execute(
        "SELECT 1 FROM messages WHERE session_id=? AND role IN ('assistant','tool') LIMIT 1",
        (session_id,)).fetchone() is None, 'assistant or tool activity before Stop')


def require_stop_boundary(store, reservation):
    """The owner's Stop settles this admission generation as interrupted and leaves at most the one
    canonical boundary row. Returns 'canonical' or 'none' (a supported path with no assistant/tool row)."""
    from agent.turn_failure_copy import AUTOMATION_INTERRUPTED_NOTICE, FAILED_TURN_DISPLAY_KIND
    expected = (reservation['admission_id'], reservation['session_id'], reservation['generation'],
                reservation['epoch'], 'terminal', 'interrupted')
    settled = store.execute(
        "SELECT admission_id,target_session_id,generation,owner_epoch,status,outcome "
        "FROM session_admissions WHERE admission_id=?", (reservation['admission_id'],)).fetchone()
    require(tuple(settled or ()) == expected, 'Stop did not settle this exact generation as interrupted')
    rows = [tuple(row) for row in store.execute(
        "SELECT role,content,tool_calls,tool_call_id,tool_name,display_kind FROM messages "
        "WHERE session_id=? AND role IN ('assistant','tool') ORDER BY id", (reservation['session_id'],))]
    if not rows:
        return 'none'
    require(rows == [('assistant', AUTOMATION_INTERRUPTED_NOTICE, None, None, None, FAILED_TURN_DISPLAY_KIND)],
            'stopped turn did not end on the confirmed interruption boundary')
    return 'canonical'


def collected(home, store, reservation, kernel):
    from tests.waiting import wait_until
    from tests.gateway.fixtures.local_recovery_probe import control
    from tools.autonomous_resources import CGROUP_ROOT, check_autonomous_boundary
    from hermes_cli.kanban_runtime import process_start_time
    scope = CGROUP_ROOT / kernel['worker_cgroup'].lstrip('/')
    wait_until(lambda: not scope.exists() and listed_units() == [UNIT], timeout=20, interval=.2, what='worker scope collection')
    require_same_gateway(kernel, control(home, 'identify'), check_autonomous_boundary(pid=None)['gateways'],
                         process_start_time(kernel['gateway']['main_pid']))
    require(kernel.get('pre_stop_clean') is True, 'pre-Stop transcript was not proven clean')
    require(not (home / 'hook-effect').exists(), 'unexpected tool activity after Stop')
    stop_boundary = require_stop_boundary(store, reservation)
    return dict(kernel=kernel, placement='native-cgroup-v2', same_gateway=True, post_stop_same_gateway=True,
                no_tool_calls=True, worker_scope_removed=True, pre_stop_clean=True, stop_boundary=stop_boundary)


def expose_drivers():
    # Expose trusted test drivers as tests.* only, not the source runtime.
    tests = ModuleType('tests')
    tests.__path__ = [str(FIXTURES.parents[1])]
    sys.modules['tests'] = tests


def run(policy_root, maintenance=False):
    if maintenance:
        require(bool(os.environ.get('HERMES_PROOF_NETNS')), 'missing maintenance network namespace')
        require_proof_network()
        armed_maintenance(Path.cwd())
    else:
        armed_guest()
    exclusive()
    no_ambient_inputs(Path.cwd())
    private_interpreter(Path.cwd())
    source = Path(policy_root) / 'plugins/consequence_guard'
    guard = {name: (source / name).read_bytes() for name in ('__init__.py', 'plugin.yaml')}

    def stage_policy(owner):
        plugin = owner / 'plugins' / 'cto-consequence-guard'
        plugin.mkdir(parents=True)
        for name, data in guard.items():
            path = plugin / name
            path.write_bytes(data)
            path.chmod(0o400)

    expose_drivers()
    from tests.gateway.fixtures import kanban_owner_probe
    kanban_owner_probe.main(native=SimpleNamespace(daemon=daemon, reserved=partial(reserved, guard=guard), collected=collected,
        stage_policy=stage_policy, private_startup=private_startup, final_counts=final_counts,
        model_peer=lambda: HTTPServer(('127.0.0.1', 0), NativePeer)))
