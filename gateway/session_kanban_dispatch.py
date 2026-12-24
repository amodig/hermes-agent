"""Private dispatcher → co-located profile owner. No RPC decoder or durable bearer secret."""
from contextlib import contextmanager
from dataclasses import dataclass, replace
import json
import os
from pathlib import Path
import stat
import uuid
from typing import TYPE_CHECKING

from gateway.session_kanban import attempt_request_id
from persistence.core.errors import AuthorityRefusal

if TYPE_CHECKING:
    from gateway.session_policy import LocalSessionPolicy
    from hermes_cli.worker_execution_common import ExecutionIntent


# A killable board handle, not an agent. EOF (owner death), silence or an invalid
# byte fails the attempt. Only the owner can send the observed worker exit code.
_SUBMITTER = """import os, select, sys
timeout = float(sys.argv[1])
code = 1
while select.select([0], [], [], timeout)[0]:
    byte = os.read(0, 1)
    if byte != b'\\xff':
        code = byte[0] if byte else 1
        break
    timeout = float(sys.argv[2])
print(sys.argv[3] + str(code), flush=True)
raise SystemExit(code)
"""


class EmbeddedHandoff:
    def __init__(self, runner, loop):
        self.runner = runner
        self.loop = loop
        self.pending = []  # accessed only by the serialized watcher tick

    def require_owner(self, assignee):
        import sys
        from gateway.session_authorities import authority_for_home
        from hermes_cli.profiles import resolve_profile_env
        home = Path(resolve_profile_env(assignee)).resolve(strict=True)
        owner = authority_for_home(self.runner, home)
        if (sys.platform != 'linux' or owner is None or owner.retiring or getattr(owner, 'retired', False) or Path(owner.profile_id) != home
                or not self.loop.is_running() or self.runner._kanban_shutdown_requested()):
            raise AuthorityRefusal('kanban_owner_not_served')
        return owner

    def prepare(self, conn, board, claim, task, workspace, branch, ttl, candidate, pair):
        import subprocess
        import sys
        from hermes_cli import kanban_db as kb, kanban_db_dispatch as dispatch, kanban_db_workspace as ws
        from hermes_cli.kanban_db_connect import composite_write_txn, defer_post_commit
        from hermes_cli.kanban_db_lifecycle_evidence import _retain_review_candidate
        from hermes_cli.kanban_worker_client import admission_answer_budget, OWNER_WAIT_S
        from hermes_cli.kanban_worker_runtime import _worker_processes
        child = None
        try:
            with composite_write_txn(conn):
                claimed = claim(conn, task.id, ttl_seconds=ttl, expected_task=task, expect_assignee=task.assignee,
                                fire_hook=False)
                if claimed is None:
                    return None
                kind = ws.effective_workspace_kind(claimed)
                ws.set_workspace_path(conn, task.id, workspace, kind=kind)
                if kind == 'worktree':
                    ws.set_branch_name(conn, task.id, branch if branch is not None else claimed.branch_name or f'wt/{task.id}')
                with dispatch._open_worker_log(claimed, board) as log:
                    child = subprocess.Popen([sys.executable, '-I', '-S', '-c', _SUBMITTER,
                        str(admission_answer_budget()), str(OWNER_WAIT_S), dispatch.KANBAN_WORKER_EXIT_TRAILER],
                        # detached-spawn: ok — the submitter starts no child, exits on owner pipe EOF or timeout, and is reaped by the dispatcher
                        env={}, cwd='/', stdin=subprocess.PIPE, stdout=log, stderr=log, start_new_session=True)
                    if child.stdin is None:
                        raise AuthorityRefusal('kanban_submitter_unavailable')
                    os.set_blocking(child.stdin.fileno(), False)  # never stall the owner loop on a stopped submitter
                dispatch._set_worker_pid(conn, task.id, child.pid, run_id=claimed.current_run_id,
                                         claim_lock=claimed.claim_lock, board=board)
                attempt = prepare_dispatch_attempt(self.runner, conn, board=board, claimed=claimed)
                if attempt.execution_intent is None:
                    raise AuthorityRefusal('kanban_executor_grant_unavailable')
                if candidate:
                    review = attempt.execution_intent.review or {}
                    if not all(pair) or pair != (review.get('base'), review.get('head')):
                        raise AuthorityRefusal('stale_kanban_claim')
                    if (claimed.lifecycle_contract or {}).get('kind') in {'code', 'review', 'validation'}:
                        _retain_review_candidate(conn, claimed, candidate, review)
                if self.require_owner(task.assignee) is not attempt.authority:
                    raise AuthorityRefusal('kanban_owner_not_served')
                ws._maybe_emit_scratch_tip(conn, task.id, kind)
                defer_post_commit(lambda: kb._fire_task_hook('kanban_task_claimed', claimed, task.id, claimed.current_run_id), conn=conn)
                defer_post_commit(lambda: kb._fire_worker_spawned_hook(conn, claimed, str(workspace), child.pid, board=board), conn=conn)
            _worker_processes[child.pid] = child
            self.pending.append((attempt, child))
            return claimed
        except BaseException:
            if child is not None:
                if child.stdin is not None:
                    child.stdin.close()
                child.kill()
                child.wait(timeout=5)
            raise

    def flush(self):
        import asyncio
        import logging
        pending, self.pending = self.pending, []
        for attempt, child in pending:
            operation = self._observe(attempt, child)
            try:
                job = asyncio.run_coroutine_threadsafe(operation, self.loop)
            except RuntimeError:
                operation.close()
                child.stdin.close()
                continue
            def finished(future, pipe=child.stdin):
                pipe.close()
                if not future.cancelled() and future.exception() is not None:
                    logging.getLogger(__name__).warning('Embedded Kanban handoff refused: %s', type(future.exception()).__name__)
            job.add_done_callback(finished)

    async def _observe(self, attempt, child):
        import asyncio
        from gateway.session_persistence import authority_persistence
        from gateway.session_kanban import _worker_result
        from hermes_cli.kanban_worker_client import admission_answer_budget
        owner = attempt.authority
        context = json.loads(attempt.policy.kanban_json)
        if self.require_owner(context['profile']) is not owner:
            raise AuthorityRefusal('kanban_owner_not_served')
        if not hasattr(owner, '_kanban_attempts'):
            owner._kanban_attempts = {}
        attempts = owner._kanban_attempts
        attempts[attempt.attempt_id] = attempt
        try:
            accepted = await asyncio.wait_for(admit_dispatch_attempt(attempt), admission_answer_budget())
            store = authority_persistence(owner)
            while True:
                row = await asyncio.wait_for(asyncio.to_thread(store.admissions.get,
                    admission_id=accepted['receipt']['admission_id']), 30)
                if row.status in {'terminal', 'unknown'}:
                    def terminal_code():
                        with attempt.open_board() as board:
                            return _worker_result(board, context).get('exit_code', 1)
                    code = await asyncio.to_thread(terminal_code) if row.status == 'terminal' else 1
                    os.write(child.stdin.fileno(), bytes([code]))
                    return
                os.write(child.stdin.fileno(), b'\xff')  # an answer from this owner, not a renewed grant
                await asyncio.sleep(1)
        finally:
            attempts.pop(attempt.attempt_id, None)


@dataclass(frozen=True, eq=False, repr=False)
class DispatchAttempt:
    authority: object
    policy: 'LocalSessionPolicy'
    secrets: dict
    execution_intent: 'ExecutionIntent | None'
    execution_refusal: str | None
    board_identity: tuple
    workspace_identity: tuple
    submitter: tuple
    attempt_id: str

    @contextmanager
    def open_board(self):
        from contextlib import closing
        import time
        from hermes_cli import kanban_db as kb
        from hermes_cli.kanban_db_connect import _dispatch_admission_lock, connect
        if self.policy.kanban_json is None:
            raise AuthorityRefusal('invalid_kanban_board')
        context = json.loads(self.policy.kanban_json)
        deadline = time.monotonic() + 10
        with kb.pin_first_board_resolution():
            while True:
                with _dispatch_admission_lock(allow_nested=True) as held:
                    if held:
                        path = kb.kanban_db_path(context['board'])
                        info = path.stat()
                        if (str(path.resolve(strict=True)) != context['db'] or
                                (info.st_dev, info.st_ino) != self.board_identity[-2:]):
                            raise AuthorityRefusal('invalid_kanban_board')
                        conn = connect(board=context['board'])
                        break
                if time.monotonic() >= deadline:
                    raise AuthorityRefusal('kanban_board_busy')
                time.sleep(.05)
            with closing(conn):
                if getattr(conn, '_hermes_kanban_file_identity', None) != self.board_identity:
                    raise AuthorityRefusal('invalid_kanban_board')
                yield conn

    def on_board(self, operation, **kwargs):
        with self.open_board() as conn:
            return operation(self, conn, **kwargs)

    def check_claim(self, conn, context):
        from hermes_cli.kanban_db_connect import canonical_dispatch_db
        from hermes_cli.worker_execution_policy import _review_context, _workspace_head_from_identity, capture_git_identity
        if (str(canonical_dispatch_db(conn, context['board'])) != context['db']
                or conn._hermes_kanban_file_identity != self.board_identity
                or _workspace_identity(context['workspace']) != self.workspace_identity
                or _live_submitter(conn, context) != self.submitter):
            raise AuthorityRefusal('stale_kanban_claim')
        intent = self.execution_intent
        if intent is not None and (
            (intent.workspace['device'], intent.workspace['inode']) != self.workspace_identity
            or capture_git_identity(context['workspace']) != intent.git
            or _review_context(conn, context['task_id']) != (intent.role, intent.review)
            or (intent.review is not None and (intent.git is None or _workspace_head_from_identity(intent.git) != intent.review['head']))
        ):
            raise AuthorityRefusal('stale_kanban_claim')


def _workspace_identity(path):
    workspace = Path(path)
    info = workspace.stat()
    if workspace != workspace.resolve(strict=True) or not stat.S_ISDIR(info.st_mode):
        raise AuthorityRefusal('stale_kanban_claim')
    return info.st_dev, info.st_ino


def _live_submitter(conn, context):
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_dispatch import _process_fingerprint
    row = conn.execute(
        "SELECT t.worker_pid, t.worker_started_at FROM tasks t JOIN task_runs r ON r.id=t.current_run_id "
        "WHERE t.id=? AND r.task_id=t.id AND r.id=? AND t.status='running' AND r.status='running' "
        "AND r.ended_at IS NULL AND t.claim_lock=? AND r.claim_lock=t.claim_lock "
        "AND t.assignee=? AND r.profile=t.assignee AND t.workspace_path=? "
        "AND r.worker_pid=t.worker_pid AND r.worker_started_at=t.worker_started_at "
        "AND t.claim_expires>unixepoch() AND r.claim_expires>unixepoch()",
        (context['task_id'], context['run_id'], context['claim_lock'], context['profile'], context['workspace']),
    ).fetchone()
    if (not row or not context['claim_lock'].startswith(kb._host_prefix()) or not row[0] or not row[1]
            or not kb._pid_alive(row[0]) or _process_fingerprint(row[0]) != row[1]):
        raise AuthorityRefusal('stale_kanban_claim')
    return tuple(row)


def prepare_dispatch_attempt(runner, conn, *, board, claimed):
    """On the dispatcher thread, with its claim DB open. Nothing returned goes to the submitter."""
    from gateway.session_authorities import authority_for_home, owner_scope
    from gateway.session_kanban import build_kanban_policy
    from gateway.session_local import load_profile_config
    from gateway.session_policy_credentials import _route_paths
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import canonical_dispatch_db
    from hermes_cli.kanban_worker_runtime import _execution_refusal_code
    from hermes_cli.profiles import resolve_profile_env
    from hermes_cli.worker_execution_policy import resolve_execution_intent

    canonical_dispatch_db(conn, board)  # Before reading any assignee config or entering its profile.
    home = Path(resolve_profile_env(claimed.assignee)).resolve(strict=True)
    owner = authority_for_home(runner, home)
    if owner is None or owner.retiring or Path(owner.profile_id) != home:
        raise AuthorityRefusal('kanban_owner_not_served')
    attempt_id = uuid.uuid4().hex
    params = dict(board=board, task_id=claimed.id, run_id=claimed.current_run_id, claim_lock=claimed.claim_lock)
    with kb.pin_first_board_resolution(), kb.write_txn(conn):
        with owner_scope(owner):
            policy, secrets = build_kanban_policy(conn, params, load_profile_config(home), profile_home=home)
            if secrets:
                # A card authenticates its selected route, not every provider or tool in the profile.
                route = _route_paths(policy)
                secrets = {path: value for path, value in secrets.items() if path in route}
        context = json.loads(policy.kanban_json)
        submitter = _live_submitter(conn, context)
        # The claim is the unit of non-replay; re-opening it after a crash cannot issue a second intent.
        changed = conn.execute(
            "UPDATE task_runs SET metadata=json_set(coalesce(metadata,'{}'),'$.dispatch_attempt',?) "
            "WHERE id=? AND json_type(coalesce(metadata,'{}'),'$.dispatch_attempt') IS NULL "
            "AND NOT EXISTS (SELECT 1 FROM task_events WHERE run_id=task_runs.id AND kind='owner_admitted')",
            (attempt_id, claimed.current_run_id))
        if changed.rowcount != 1:
            raise AuthorityRefusal('kanban_attempt_consumed')
        intent, reason = resolve_execution_intent(profile_home=str(home), workspace=context['workspace'],
            task_id=claimed.id, profile=claimed.assignee, board=board, db_path=context['db'], preparation_id=attempt_id,
            claim_connection=conn)
        context['attempt_id'] = attempt_id
        return DispatchAttempt(owner, replace(policy, kanban_json=json.dumps(context)), secrets, intent,
                               None if intent is not None else _execution_refusal_code(reason),
                               conn._hermes_kanban_file_identity, _workspace_identity(context['workspace']),
                               submitter, attempt_id)


async def admit_dispatch_attempt(attempt):
    """Owner-loop half of the private handoff. A partial commit may be settled, never replayed."""
    from dataclasses import asdict
    import psutil
    from gateway.owner_identity import host_owner_subject
    from gateway.session_authorities import async_owner_scope
    from gateway.session_contract import SessionActor, Submission
    from gateway.session_local import create_local_session
    from gateway.session_persistence import authority_persistence
    from gateway.session_runtime_workers import tracked_write
    from hermes_cli import kanban_db as kb
    from hermes_cli.process_identity import worker_birth
    from persistence.authority.bindings import local_session_id
    from persistence_assembly import store_location

    owner = attempt.authority
    owner._require_admission_open()
    context = json.loads(attempt.policy.kanban_json)
    request = attempt_request_id(context)
    actor = SessionActor(host_owner_subject(), owner.profile_id, frozenset({'session:create', 'session:submit'}), 'dispatcher')
    sid = local_session_id(owner.profile_id, actor.subject, request)
    store = authority_persistence(owner)

    def consume():
        with attempt.open_board() as conn, kb.write_txn(conn):
            attempt.check_claim(conn, context)
            cur = conn.execute(
                "UPDATE task_runs SET metadata=json_set(metadata,'$.owner_consumed',1) WHERE id=? "
                "AND json_extract(metadata,'$.dispatch_attempt')=? AND json_type(metadata,'$.owner_consumed') IS NULL",
                (context['run_id'], attempt.attempt_id))
            if cur.rowcount != 1:
                raise AuthorityRefusal('kanban_attempt_consumed')
            kb._append_event(conn, context['task_id'], 'owner_admitted', {
                'db': str(store_location(store.scope) or store.scope.profile_dir), 'pid': os.getpid(),
                'birth': worker_birth(psutil.Process()), 'request_id': request, 'session_id': sid,
                'attempt_id': attempt.attempt_id}, run_id=context['run_id'])

    await tracked_write(owner, consume)
    async with async_owner_scope(owner):
        ref = create_local_session(owner, actor, {'request_id': request},
                                   trusted_policy=attempt.policy, trusted_secrets=attempt.secrets)
        if ref.session_id != sid or store.bindings.receipt(sid).policy.get('kanban_json') != attempt.policy.kanban_json:
            raise AuthorityRefusal('stale_kanban_admission')
        card = {k: context[k] for k in ('board', 'task_id', 'run_id', 'attempt_id')}
        receipt = await owner.submit(actor, Submission(request, ref, {
            'text': f'work kanban task {context["task_id"]}', 'finite': True}, 'queue'), _kanban_card=card)
    return {'session_id': sid, 'receipt': asdict(receipt)}


def _sealed_executor(generation, attempt_id, pin):
    from hermes_cli.kanban_runtime import RuntimeIdentity, same_code_identity
    from hermes_cli.kanban_runtime_generation import generation_manifest
    sealed = generation_manifest(generation.root, verify=True)
    identity = RuntimeIdentity.from_value(sealed['identity'])
    exe = generation.root / sealed['executable']
    if (not exe.resolve(strict=True).is_relative_to(generation.root) or not identity.generation
            or not identity.dependency_fingerprint or not same_code_identity(identity, generation.identity)):
        raise AuthorityRefusal('invalid_kanban_executor')
    return identity, [str(exe), '-I', '-S', str(generation.root / 'bootstrap.py'), '--kanban-managed-executor', attempt_id, pin]


def launch_dispatch_executor(attempt, conn, *, admission_id=None):
    """Owner's pre-import Popen. No submitter-provided environment, no unscoped fallback."""
    import subprocess
    import secrets
    from hermes_cli.kanban_runtime_generation import _activation_pin
    from gateway.session_managed_worker import WORKER_POPEN
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_runtime import prospective_identity
    from hermes_cli.kanban_runtime_generation import cleanup_runtime_generation, prepare_runtime_generation
    from gateway.systemd_scope import autonomous_worker_scope_argv, require_autonomous_boundary, systemd_user_bus_env

    require_autonomous_boundary()
    context = json.loads(attempt.policy.kanban_json)
    if admission_id is not None:
        _started_admission(attempt, context, admission_id)
    with kb.write_txn(conn):
        attempt.check_claim(conn, context)
        consumed = conn.execute(
            "UPDATE task_runs SET metadata=json_set(metadata,'$.executor_launched',1) WHERE id=? "
            "AND json_extract(metadata,'$.dispatch_attempt')=? AND json_extract(metadata,'$.owner_consumed')=1 "
            "AND json_type(metadata,'$.executor_launched') IS NULL", (context['run_id'], attempt.attempt_id))
        if consumed.rowcount != 1:
            raise AuthorityRefusal('kanban_attempt_consumed')
    generation = prepare_runtime_generation(prospective_identity(), workspace=context['workspace'],
        profile_home=attempt.authority.profile_id, project_plugins_enabled=False)
    try:
        nonce = secrets.token_hex(32)
        pin = _activation_pin(nonce, context['db'], attempt.board_identity[-2:])
        _, command = _sealed_executor(generation, attempt.attempt_id, pin)
        require_autonomous_boundary()  # capacity may have changed during sealing
        argv, _ = autonomous_worker_scope_argv(command, unit_suffix=f"kanban-{context['task_id']}-run-{context['run_id']}")
        env = dict(generation.env, HOME=str(Path.home()), HERMES_KANBAN_HOME=attempt.board_identity[0])
        process = subprocess.Popen(argv, cwd=generation.root, env=systemd_user_bus_env(env),
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **WORKER_POPEN)
    except BaseException:
        cleanup_runtime_generation(generation.root, force=True)
        raise
    process._kanban_dispatch = (attempt, generation)  # ty: ignore[missing-attribute]  # owner metadata on this Popen only
    process._kanban_nonce = nonce  # ty: ignore[missing-attribute]  # retained only on the executor handle
    return process


def _started_admission(attempt, context, admission_id):
    from gateway.session_authorities import authority_for_home, require_serving
    from gateway.owner_identity import host_owner_subject
    from gateway.session_persistence import authority_persistence
    from persistence.authority.bindings import local_session_id
    owner = attempt.authority
    require_serving(owner)
    if authority_for_home(owner.runner, Path(owner.profile_id)) is not owner:
        raise AuthorityRefusal('kanban_owner_not_served')
    owner._require_admission_open()
    store = authority_persistence(owner)
    row = store.admissions.get(admission_id=admission_id)
    principal = host_owner_subject()
    request = attempt_request_id(context)
    sid = local_session_id(owner.profile_id, principal, request)
    if (row is None or (row.status, row.principal_id, row.request_id, row.target_session_id) != (
            'started', principal, request, sid)
            or row.owner_epoch != owner.epoch or store.runtime.current_epoch() != owner.epoch
            or row.payload.get('kanban_card_v1') != {k: context[k] for k in ('board', 'task_id', 'run_id', 'attempt_id')}):
        raise AuthorityRefusal('stale_kanban_admission')
    binding = store.bindings.receipt(sid)
    if ((binding.session_id, binding.profile_id, binding.principal_id, binding.request_id) != (
            sid, owner.profile_id, principal, request) or binding.policy.get('kanban_json') != attempt.policy.kanban_json):
        raise AuthorityRefusal('stale_kanban_admission')
    return row, binding.policy


def _executor_witness(attempt, context, admission_id, process, hello):
    import psutil
    from gateway.session_worker_reservation import verify_worker_identity
    from hermes_cli.kanban_db_dispatch import _process_fingerprint
    from hermes_cli.kanban_runtime import verify_worker_ready
    from hermes_cli.kanban_runtime_generation import _activation_pin
    from hermes_cli.worker_execution_policy import seal_execution_intent
    from tools.autonomous_resources import check_autonomous_worker, WORKER_SCOPE_PREFIX, WORKER_SCOPE_SUFFIX

    launched, generation = getattr(process, '_kanban_dispatch', (None, None))
    if launched is not attempt:
        raise AuthorityRefusal('invalid_kanban_executor')
    pid, birth = verify_worker_identity(process, hello)
    pin = _activation_pin(process._kanban_nonce, context['db'], attempt.board_identity[-2:])
    manifest, command = _sealed_executor(generation, attempt.attempt_id, pin)
    if (pid == attempt.submitter[0] or not Path(f'/proc/{pid}/exe').samefile(command[0])
            or psutil.Process(pid).cmdline() != command or hello.get('phase') != 'pre_import'):
        raise AuthorityRefusal('invalid_kanban_executor')
    actual = verify_worker_ready(hello, manifest, pid=pid, preparation_id=attempt.attempt_id)
    unit = f"{WORKER_SCOPE_PREFIX}kanban-{context['task_id']}-run-{context['run_id']}{WORKER_SCOPE_SUFFIX}"
    if Path(check_autonomous_worker(pid)['worker_cgroup']).name != unit:
        raise AuthorityRefusal('invalid_kanban_executor_scope')
    fingerprint = _process_fingerprint(pid)
    if not fingerprint:
        raise AuthorityRefusal('invalid_kanban_executor')
    witness = dict(attempt_id=attempt.attempt_id, pid=pid, birth=birth, started_at=fingerprint,
                   submitter=list(attempt.submitter), board_file=list(attempt.board_identity[-2:]),
                   claim_lock=context['claim_lock'], runtime_identity=actual.as_dict(), admission_id=admission_id)
    section = None
    if attempt.execution_intent is None:
        witness['execution_refusal'] = attempt.execution_refusal
    else:
        grant, refusal = seal_execution_intent(attempt.execution_intent, actual)
        if grant is None or refusal is not None:
            raise AuthorityRefusal('invalid_kanban_executor')
        section = grant.bind(context['run_id'], context['claim_lock'])
        witness['execution_digest'] = section['digest']
    return witness, section, unit


def reserve_dispatch_executor(attempt, conn, *, admission_id, process, hello):
    """Fence the child before reserving its transcript. Neither commit releases the pipe."""
    from gateway.session_worker_reservation import reserve_admission_worker, verify_worker_identity
    from hermes_cli import kanban_db as kb
    from tools.autonomous_resources import check_autonomous_worker

    owner = attempt.authority
    context = json.loads(attempt.policy.kanban_json)
    row, _ = _started_admission(attempt, context, admission_id)
    principal = row.principal_id
    witness, _, unit = _executor_witness(attempt, context, admission_id, process, hello)
    pid, birth = witness['pid'], witness['birth']

    with kb.write_txn(conn):
        attempt.check_claim(conn, context)
        cur = conn.execute(
            "UPDATE task_runs SET metadata=json_set(metadata,'$.dispatch_executor',json(?)) "
            "WHERE id=? AND json_extract(metadata,'$.dispatch_attempt')=? AND json_extract(metadata,'$.owner_consumed')=1 "
            "AND json_extract(metadata,'$.executor_launched')=1 AND json_type(metadata,'$.dispatch_executor') IS NULL",
            (json.dumps(witness), context['run_id'], attempt.attempt_id))
        if cur.rowcount != 1:
            raise AuthorityRefusal('kanban_attempt_consumed')
        kb._append_event(conn, context['task_id'], 'executor_prepared', witness, run_id=context['run_id'])
    # Upstream performs the exact child/birth/principal/generation check again in its own store.
    scope = reserve_admission_worker(owner, admission_id=admission_id, process=process, principal_id=principal,
                                     hello=hello, worker_subject=principal)
    try:
        with kb.write_txn(conn):
            attempt.check_claim(conn, context)
            if (verify_worker_identity(process, hello) != (pid, birth)
                    or Path(check_autonomous_worker(pid)['worker_cgroup']).name != unit):
                raise AuthorityRefusal('invalid_kanban_executor')
            marked = conn.execute(
                "UPDATE task_runs SET metadata=json_set(metadata,'$.reserved_execution',?) WHERE id=? "
                "AND json_extract(metadata,'$.dispatch_attempt')=? AND json_extract(metadata,'$.dispatch_executor')=json(?) "
                "AND json_type(metadata,'$.reserved_execution') IS NULL",
                (scope['execution_id'], context['run_id'], attempt.attempt_id, json.dumps(witness)))
            if marked.rowcount != 1:
                raise AuthorityRefusal('stale_kanban_claim')
            reserved = dict(witness, **{k: scope[k] for k in ('execution_id', 'epoch', 'generation', 'session_id', 'profile_id')})
            kb._append_event(conn, context['task_id'], 'executor_reserved', reserved, run_id=context['run_id'])
    except Exception:
        from gateway.session_worker_reservation import lose_admission_worker
        lose_admission_worker(owner, {'admission_id': admission_id}, scope)
        raise
    process._kanban_reserved = (json.dumps(hello), dict(scope), reserved)
    return scope


def lose_dispatch_reservation(owner, row):
    from gateway.session_persistence import authority_persistence
    store = authority_persistence(owner)
    aid = row['admission_id']
    execution_id = 'admission-worker:' + aid
    if store.admissions.get(admission_id=aid).status == 'unknown':
        return  # the board-side partial commit handler already revoked it
    if store.worker_executions.execution_session(execution_id=execution_id) is not None:
        store.worker_executions.lose_reservation(epoch=owner.epoch, admission_id=aid,
            execution_id=execution_id, generation=row['generation'])
    else:
        store.admissions.mark_unknown(epoch=owner.epoch, admission_id=aid, generation=row['generation'])


def _secret_strings(value):
    if isinstance(value, str) and value:
        yield value
    elif isinstance(value, (dict, list)):
        for item in value.values() if isinstance(value, dict) else value:
            yield from _secret_strings(item)


def activate_dispatch_executor(attempt, conn, *, process, worker):
    """One private release. Never recover the nonce, assignment secret or frame from a ledger."""
    from dataclasses import asdict
    import hashlib
    from agent.managed_worker import encode_frame, validate_bootstrap
    from gateway.session_authorities import owner_scope
    from gateway.session_contract import SessionRef
    from gateway.session_managed_worker import _bootstrap
    from gateway.session_persistence import authority_persistence
    from gateway.session_policy import restore_policy
    from gateway.session_policy_credentials import config_reference
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_worker_runtime import _write_worker_grant
    from persistence.authority.vocabulary import admission_fingerprint
    from gateway.session_worker_reservation import verify_worker_identity
    from tools.autonomous_resources import check_autonomous_worker

    if (worker is None or worker.process is not process
            or getattr(process, '_kanban_dispatch', (None,))[0] is not attempt
            or not getattr(process, '_kanban_reserved', None)):
        raise AuthorityRefusal('invalid_kanban_executor')
    if attempt.execution_intent is None or attempt.execution_refusal is not None:
        raise AuthorityRefusal('kanban_executor_grant_unavailable')
    owner = attempt.authority
    context = json.loads(attempt.policy.kanban_json)
    hello_json, scope, reserved = process._kanban_reserved
    admission_id = reserved['admission_id']
    attempt.check_claim(conn, context)
    row, stored = _started_admission(attempt, context, admission_id)
    hello = json.loads(hello_json)
    witness, section, unit = _executor_witness(attempt, context, admission_id, process, hello)
    if reserved != witness | {k: scope[k] for k in ('execution_id', 'epoch', 'generation', 'session_id', 'profile_id')}:
        raise AuthorityRefusal('invalid_kanban_executor')
    ref = SessionRef(owner.profile_id, row.target_session_id)
    with owner_scope(owner, hydrate_secrets=True):
        policy = restore_policy(stored)
        expected_ref = config_reference(owner, ref.session_id, attempt.policy, attempt.secrets) if attempt.secrets else None
        if policy != replace(attempt.policy, config_secret_ref=expected_ref):
            raise AuthorityRefusal('stale_kanban_admission')
        frame = _bootstrap(owner, ref, asdict(row), policy, dict(scope))
    worker.secrets.extend(v for v in (frame['api_key'], scope['secret']) if isinstance(v, str) and v)
    worker.secrets.extend(_secret_strings(attempt.secrets))
    validate_bootstrap(frame, pid=witness['pid'])
    if frame['scope'] != scope or frame['policy'].get('kanban_json') != attempt.policy.kanban_json:
        raise AuthorityRefusal('stale_kanban_admission')
    grant = dict(grant=True, preparation_id=attempt.attempt_id, runtime_identity=witness['runtime_identity'],
                 run_id=context['run_id'], claim_lock=context['claim_lock'], worker_execution=section,
                 worker_context={k: context[k] for k in ('board', 'task_id', 'profile', 'workspace')} | {'db_path': context['db']})
    packet = encode_frame(dict(nonce=process._kanban_nonce, bootstrap=frame, grant=grant, reservation=reserved))
    digest = hashlib.sha256(packet).hexdigest()
    # Commit consumption BEFORE any byte can escape. A partial write, timeout or lost reply
    # leaves the original executor fence in place; no second sender can win this CAS.
    with kb.write_txn(conn):
        attempt.check_claim(conn, context)
        marked = conn.execute(
            "UPDATE task_runs SET metadata=json_set(metadata,'$.dispatch_activation',?) WHERE id=? "
            "AND json_extract(metadata,'$.dispatch_attempt')=? AND json_extract(metadata,'$.reserved_execution')=? "
            "AND json_extract(metadata,'$.dispatch_executor')=json(?) AND json_type(metadata,'$.dispatch_activation') IS NULL",
            (digest, context['run_id'], attempt.attempt_id, scope['execution_id'], json.dumps(witness)))
        if marked.rowcount != 1:
            raise AuthorityRefusal('kanban_attempt_consumed')
    with kb.write_txn(conn):
        metadata = json.loads(conn.execute("SELECT metadata FROM task_runs WHERE id=?", (context['run_id'],)).fetchone()[0])
        if (metadata.get('dispatch_activation') != digest or metadata.get('dispatch_executor') != witness
                or metadata.get('dispatch_attempt') != attempt.attempt_id or metadata.get('reserved_execution') != scope['execution_id']):
            raise AuthorityRefusal('stale_kanban_claim')
        for kind, expected in (('executor_prepared', witness), ('executor_reserved', reserved)):
            events = conn.execute("SELECT payload FROM task_events WHERE task_id=? AND run_id=? AND kind=? LIMIT 2",
                                  (context['task_id'], context['run_id'], kind)).fetchall()
            if len(events) != 1 or json.loads(events[0][0]) != expected:
                raise AuthorityRefusal('invalid_kanban_executor')
        row, current = _started_admission(attempt, context, admission_id)
        if current != stored:
            raise AuthorityRefusal('stale_kanban_admission')
        store = authority_persistence(owner)
        claim = admission_fingerprint(canonical_target=scope['session_id'],
            payload={k: v for k, v in scope.items() if k != 'epoch'} | {'principal': row.principal_id})
        record = store.worker_executions.verify_claim(execution_id=scope['execution_id'], session_id=scope['session_id'],
            generation=scope['generation'], adoption_secret=claim)
        if (record.status != 'registered' or record.owner_epoch != scope['epoch']
                or (row.owner_epoch, row.generation) != (scope['epoch'], scope['generation'])
                or any(store.sessions.get(s).runtime_generation != row.generation for s in {scope['session_id'], ref.session_id})):
            raise AuthorityRefusal('stale_kanban_admission')
        attempt.check_claim(conn, context)
        if (verify_worker_identity(process, hello) != (scope['pid'], scope['birth'])
                or Path(check_autonomous_worker(scope['pid'])['worker_cgroup']).name != unit):
            raise AuthorityRefusal('invalid_kanban_executor')
        fd = process.stdin.fileno()
        os.set_blocking(fd, False)
        try:
            with owner.runner._kanban_grant_guard():
                if worker.stop.is_set() or owner.runner._kanban_shutdown_requested():
                    raise AuthorityRefusal('managed_worker_stopped')
                _write_worker_grant(fd, packet)
        finally:
            os.set_blocking(fd, True)
