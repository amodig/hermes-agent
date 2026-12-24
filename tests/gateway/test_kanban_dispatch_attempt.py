"""Private dispatcher protocol. Real owner ledger, board, sealed interpreter and managed hello.

Disposable cgroup inventory and an adoption probe; no host unit, provider or daemon.
"""
from contextlib import closing
import json
import os
import sqlite3
import subprocess
import sys

import pytest

from gateway.session_kanban import run_task
from gateway.session_kanban_dispatch import (
    activate_dispatch_executor,
    admit_dispatch_attempt, launch_dispatch_executor, prepare_dispatch_attempt, reserve_dispatch_executor,
)
from hermes_cli import kanban_db as kb
from hermes_cli.kanban_db_connect import connect
from hermes_cli.kanban_owner_recovery import owner_reclaim_blocked
from persistence.core.errors import AuthorityRefusal
from tests.fixtures.storage_holder import raw_holder
from tests.fixtures.storage_read import transcript_rows
from tests.gateway.test_kanban_finite_admission import _CONFIG, kanban_owner
from tests.hermes_cli.test_kanban_runtime_generation import installation, runtime_storage
from tests.tools.test_autonomous_resources import GATEWAY_GROUP, WORKERS, host
from tools.autonomous_resources import check_autonomous_worker
from gateway.systemd_scope import require_autonomous_boundary


@pytest.fixture
def submitter():
    with subprocess.Popen([sys.executable, '-I', '-S', '-c', 'import sys; sys.stdin.read()'],
                          stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            yield proc
        finally:
            proc.stdin.close()
            proc.wait(timeout=10)


@pytest.mark.asyncio
# health: allow F811 -- pytest injects kanban_owner by imported fixture name
async def test_matching_claim_in_another_database_never_admits(kanban_owner, tmp_path):
    owner = kanban_owner(_CONFIG)
    foreign = tmp_path / 'copy.db'
    try:
        with closing(connect(board='owned')) as canonical, closing(sqlite3.connect(foreign)) as copy:
            canonical.backup(copy)
        with closing(connect(foreign)) as copy:
            assert kb.get_task(copy, owner.task.id).claim_lock == owner.task.claim_lock
            with pytest.raises(AuthorityRefusal, match='invalid_kanban_board'):
                prepare_dispatch_attempt(owner.runner, copy, board='owned', claimed=owner.task)
        with pytest.raises(AuthorityRefusal, match='kanban_executor_grant_unavailable'):
            await run_task(owner.connection, owner.params | {'db': str(foreign)})
        issued = await owner.issue()
        with pytest.raises(AuthorityRefusal, match='permission_denied'):
            await run_task(owner.connection, owner.params | {'db': str(foreign)})
        assert await run_task(owner.connection, owner.params) == issued
        assert not owner.connection.subscriptions
        with pytest.raises(AuthorityRefusal, match='kanban_attempt_consumed'):
            owner.prepare()
    finally:
        await owner.close()


@pytest.mark.asyncio
# health: allow F811 -- pytest injects kanban_owner by imported fixture name
async def test_ordinary_session_with_matching_request_id_is_not_a_card_receipt(kanban_owner):
    from gateway.session_contract import Submission
    from gateway.session_kanban import attempt_request_id
    from gateway.session_local import create_local_session
    owner = kanban_owner(_CONFIG)
    try:
        key = attempt_request_id(owner.params)
        actor = owner.connection.actor
        ref = create_local_session(owner.authority, actor, {
            'request_id': key, 'source': 'cli', 'cwd': owner.authority.profile_id, 'toolsets': []})
        await owner.authority.submit(actor, Submission(key, ref, {'text': 'ordinary turn'}, 'queue'))
        with pytest.raises(AuthorityRefusal, match='permission_denied'):
            await run_task(owner.connection, owner.params)
    finally:
        await owner.close()


@pytest.mark.asyncio
# health: allow F811 -- pytest injects kanban_owner by imported fixture name
async def test_lost_admission_answer_reads_the_commit_without_replaying(kanban_owner, monkeypatch):
    owner = kanban_owner(_CONFIG)
    try:
        attempt = owner.prepare()
        submit = owner.authority.submit
        async def lose(*args, **kwargs):
            await submit(*args, **kwargs)
            raise ConnectionError('answer lost')
        monkeypatch.setattr(owner.authority, 'submit', lose)
        with pytest.raises(ConnectionError, match='answer lost'):
            await admit_dispatch_attempt(attempt)
        params = owner.params | {'attempt_id': attempt.attempt_id}
        receipt = await run_task(owner.connection, params)
        assert await run_task(owner.connection, params) == receipt
        with pytest.raises(AuthorityRefusal, match='kanban_attempt_consumed'):
            await admit_dispatch_attempt(attempt)
        assert len(owner.authority.persistence.admissions.list(session_id=receipt['session_id'])) == 1
    finally:
        await owner.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('section,code', [(None, 'policy_not_configured'),
                                          ({'protocol': 1, 'unknown': True}, 'policy_malformed')])
# health: allow F811 -- pytest injects kanban_owner by imported fixture name
async def test_board_first_crash_never_reissues_or_synthesizes_receipt(kanban_owner, monkeypatch, section, code, submitter):
    owner = kanban_owner(_CONFIG | {'kanban': {'worker_execution': section}}, submitter_pid=submitter.pid)
    try:
        attempt = owner.prepare()
        assert attempt.execution_intent is None and attempt.execution_refusal == code
        def lost(*args, **kwargs):
            raise OSError('injected after board commit')
        monkeypatch.setattr('gateway.session_local.create_local_session', lost)
        with pytest.raises(OSError, match='after board commit'):
            await admit_dispatch_attempt(attempt)
        with pytest.raises(AuthorityRefusal, match='kanban_attempt_consumed'):
            await admit_dispatch_attempt(attempt)
        with pytest.raises(AuthorityRefusal, match='kanban_executor_grant_unavailable'):
            await run_task(owner.connection, owner.params | {'attempt_id': attempt.attempt_id})
        with closing(connect(board='owned')) as conn:
            assert conn.execute("SELECT count(*) FROM task_events WHERE kind='owner_admitted'").fetchone()[0] == 1
            assert owner_reclaim_blocked(conn, owner.task.id, releasing=True)
            submitter.stdin.close()
            submitter.wait(timeout=10)
            assert not owner_reclaim_blocked(conn, owner.task.id, releasing=True)
        assert not raw_holder(owner.authority.persistence)._read_one('SELECT count(*) FROM session_admissions')[0]
    finally:
        await owner.close()


def _stage_activation_probe(source, dependencies):
    """Run the real framed entry through its first worker.adopt; replace the RPC/model, not the gate."""
    import shutil
    from tests.hermes_cli.test_kanban_runtime_generation import REPOSITORY, _write
    for name in ('agent/managed_worker.py', 'agent/turn_author.py', 'agent/safe_worker_policy.py', 'hermes_scope.py',
                 'hermes_cli/worker_execution.py', 'hermes_cli/worker_execution_common.py',
                 'hermes_cli/worker_execution_source.py', 'hermes_cli/worker_execution_policy.py'):
        dest = source / name
        dest.parent.mkdir(exist_ok=True)
        shutil.copy2(REPOSITORY / name, dest)
    _write(source / 'agent/__init__.py', '')
    _write(source / 'agent/runtime_session_store.py', '''
class Adopted(Exception): pass
class WorkerOwnerUnavailable(Exception): pass
class RuntimeSessionStore: pass
class WorkerRPC:
    def __init__(self, home): self.home = home
    def __call__(self, verb, **scope):
        assert verb == "worker.adopt" and self.home == scope["profile_id"]
        proof = Adopted()
        proof.scope = scope
        raise proof
''')
    _write(source / 'activation_probe.py', '''
import hashlib, json, os
from agent import managed_worker as worker
from agent.runtime_session_store import Adopted
from hermes_cli.worker_startup import _retained_grant
from hermes_cli.worker_execution import _reauthorize_live_claim, WorkerExecutionUnavailable
execute = worker.execute
def probe(frame, channel, controls_in):
    try:
        execute(frame, channel, controls_in)
    except Adopted as call:
        cfg = json.loads(frame["policy"]["config_json"])
        assert cfg["model"]["api_key"] == "fixture-owner-route"
        assert cfg["providers"]["unused"]["api_key"] is None
        assert frame["api_key"] is None and frame["policy"]["config_secret_ref"] is None
        scope = call.scope
        grant = _retained_grant()
        _reauthorize_live_claim(grant)
        assert grant.execution.inspect and scope["pid"] == os.getpid()
        proof = hashlib.sha256(scope["secret"].encode()).hexdigest()
        channel.send("result", result={"final_response": proof, "session_id": scope["session_id"]})
        assert worker.read_frame(controls_in) == {"type": "finish"}
        try:
            _reauthorize_live_claim(grant)
        except WorkerExecutionUnavailable as exc:
            assert exc.code == "claim_lost"
        else:
            raise AssertionError("verification accepted a substituted executor witness")
        channel.send("finished")
worker.execute = probe
''')
    _write(dependencies / 'probe.pth', 'import activation_probe\n')


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform != 'linux', reason='Linux pre-site identity and cgroup boundary')
@pytest.mark.parametrize('case', ['invalid-frame', 'altered-frame', 'revoked-reservation', 'lost-reservation', 'withheld', 'malformed-policy',
                                  'stale-claim', 'scope-drift', 'missing-route-ref', 'activated', 'lost-delivery'])
# health: allow F811 -- pytest injects installation, kanban_owner, host by imported fixture name
async def test_exact_preimport_executor_and_partial_reservation(installation, kanban_owner, host, tmp_path, monkeypatch, case, submitter):
    import hashlib
    import select
    import tempfile
    from pathlib import Path
    import hermes_constants
    from agent.managed_worker import read_frame, encode_frame
    from gateway import session_worker_reservation as reservations
    from gateway.kanban_watchers import GatewayKanbanWatchersMixin
    from gateway.session_managed_worker import ManagedWorker
    from hermes_cli.kanban_runtime_generation import cleanup_runtime_generation
    from tools import autonomous_resources as resources

    from hermes_cli import kanban_runtime
    from tests.hermes_cli.test_worker_execution import _policy_section, _stage_plugin, _write_config
    source, dependencies, _, _, _, _ = installation
    _stage_activation_probe(source, dependencies)
    lose_reply = case == 'lost-reservation'
    authorized = case not in ('lost-reservation', 'withheld', 'malformed-policy')
    sentinel = tmp_path / 'pth-ran'
    (dependencies / 'consequence.pth').write_text(f'import pathlib; pathlib.Path({str(sentinel)!r}).touch()\n')
    # Select the disposable installation, not a made-up identity or generation manifest.
    monkeypatch.setattr(kanban_runtime, 'prospective_identity', lambda: kanban_runtime.runtime_identity(source))
    config = _CONFIG | {'model': _CONFIG['model'] | {'api_key': 'fixture-owner-route', 'base_url': 'http://127.0.0.1/v1'},
                        'providers': {'unused': {'base_url': 'https://unused.invalid/v1', 'api_key': 'fixture-unrelated'}}}
    owner = kanban_owner(config, submitter_pid=submitter.pid)
    dispatcher_home = tmp_path / 'dispatcher-cto'
    if authorized or case == 'malformed-policy':
        section = _policy_section(owner.task.workspace_path, None) if authorized else {'protocol': 1, 'unknown': True}
        _write_config(dispatcher_home, section)
        _stage_plugin(Path(owner.authority.profile_id))
        monkeypatch.setattr(hermes_constants, '_PINNED_PROCESS_HERMES_HOME', str(dispatcher_home))
        monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path))
    child = None
    try:
        attempt = owner.prepare()
        assert (attempt.execution_intent is not None) == authorized
        if authorized:
            assert attempt.execution_intent.inspect and attempt.execution_refusal is None
        receipt = await admit_dispatch_attempt(attempt)
        sid = receipt['session_id']
        store = owner.authority.persistence
        started = store.admissions.claim(epoch=owner.authority.epoch, session_id=sid)
        assert started.admission_id == receipt['receipt']['admission_id']
        host.add_process(os.getpid(), GATEWAY_GROUP)
        monkeypatch.setattr(resources, '_live_snapshot', lambda contract: host.snapshot())
        # Restore the real validators: the suite-wide verdict stub never reads this snapshot.
        monkeypatch.setattr(resources, 'check_autonomous_worker', check_autonomous_worker)
        monkeypatch.setattr('gateway.systemd_scope.require_autonomous_boundary', require_autonomous_boundary)
        def fixture_scope(command, *, unit_suffix):
            assert unit_suffix == f'kanban-{owner.task.id}-run-{owner.task.current_run_id}'
            return command, f'hermes-worker-{unit_suffix}.scope'
        monkeypatch.setattr('gateway.systemd_scope.autonomous_worker_scope_argv', fixture_scope)
        with closing(connect(board='owned')) as conn:
            child = launch_dispatch_executor(attempt, conn)
        assert select.select([child.stdout], [], [], 60)[0]
        hello = read_frame(child.stdout)
        assert hello['phase'] == 'pre_import' and hello['pid'] == child.pid != attempt.submitter[0]
        assert not sentinel.exists() and not transcript_rows(store, sid)
        wrong = WORKERS + '/hermes-worker-kanban-wrong-run-1.scope'
        host.add_scope(wrong, child.pid)
        host.add_process(child.pid, wrong)
        with closing(connect(board='owned')) as conn:
            def reserve():
                return reserve_dispatch_executor(attempt, conn, admission_id=started.admission_id,
                    process=child, hello=hello)
            with pytest.raises(AuthorityRefusal, match='invalid_kanban_executor'):
                reserve_dispatch_executor(attempt, conn, admission_id=started.admission_id, process=submitter, hello=hello)
            with pytest.raises(AuthorityRefusal, match='invalid_kanban_executor_scope'):
                reserve()
            assert not conn.execute("SELECT 1 FROM task_events WHERE kind='executor_prepared'").fetchone()
            unit = f'{WORKERS}/hermes-worker-kanban-{owner.task.id}-run-{owner.task.current_run_id}.scope'
            host.add_scope(wrong, None)
            host.add_scope(unit, child.pid)
            host.add_process(child.pid, unit)
            if lose_reply:
                upstream = reservations.reserve_admission_worker
                def commit_and_lose_reply(*args, **kwargs):
                    upstream(*args, **kwargs)
                    raise ConnectionError('injected after owner commit')
                monkeypatch.setattr(reservations, 'reserve_admission_worker', commit_and_lose_reply)
                with pytest.raises(ConnectionError, match='after owner commit'):
                    reserve()
            else:
                scope = reserve()
                assert (scope['pid'], scope['birth'], scope['generation']) == (child.pid, hello['birth'], started.generation)
            assert raw_holder(store)._read_one('SELECT count(*) FROM worker_executions')[0] == 1
            assert conn.execute("SELECT count(*) FROM task_events WHERE kind='executor_reserved'").fetchone()[0] == int(not lose_reply)
            policy_digest, refusal = conn.execute(
                "SELECT json_extract(payload,'$.execution_digest'), json_extract(payload,'$.execution_refusal') "
                "FROM task_events WHERE kind='executor_prepared'").fetchone()
            assert bool(policy_digest) == authorized
            assert refusal == (None if authorized else 'policy_malformed' if case == 'malformed-policy' else 'policy_not_configured')
            assert kb.get_task(conn, owner.task.id).worker_pid == attempt.submitter[0]
            with pytest.raises(AuthorityRefusal, match='kanban_attempt_consumed'):
                reserve()
            guard = GatewayKanbanWatchersMixin()
            owner.runner._kanban_grant_guard = guard._kanban_grant_guard
            owner.runner._kanban_shutdown_requested = guard._kanban_shutdown_requested
            worker = ManagedWorker(child)
            if case == 'activated':
                with pytest.raises(AuthorityRefusal, match='invalid_kanban_executor'):
                    activate_dispatch_executor(attempt, conn, process=child, worker=None)

            def activate():
                activate_dispatch_executor(attempt, conn, process=child, worker=worker)

            if case == 'invalid-frame':
                child.communicate(encode_frame({'scope': scope, 'runtime_identity': hello['runtime_identity']}), timeout=10)
                assert child.returncode != 0 and not sentinel.exists() and not transcript_rows(store, sid)
                return
            if case == 'altered-frame':
                from hermes_cli import kanban_worker_runtime
                send = kanban_worker_runtime._write_worker_grant
                def substitute(fd, data):
                    packet = json.loads(data)
                    packet['bootstrap']['scope']['generation'] += 1
                    send(fd, encode_frame(packet))
                monkeypatch.setattr(kanban_worker_runtime, '_write_worker_grant', substitute)
                activate()
                assert child.wait(timeout=10) != 0 and not sentinel.exists() and not transcript_rows(store, sid)
                return
            if case == 'missing-route-ref':
                from dataclasses import replace
                binding = store.bindings.receipt(sid)
                assert binding.policy['config_secret_ref']
                with monkeypatch.context() as patch:
                    patch.setattr(type(store.bindings), 'receipt', lambda self, session_id: replace(
                        binding, policy=binding.policy | {'config_secret_ref': None}))
                    with pytest.raises(AuthorityRefusal, match='stale_kanban_admission'):
                        activate()
            if case == 'revoked-reservation':
                reservations.lose_admission_worker(owner.authority, {'admission_id': started.admission_id}, scope)
                with pytest.raises(AuthorityRefusal, match='stale_kanban_admission'):
                    activate()
            if case in ('activated', 'lost-delivery'):
                if case == 'lost-delivery':
                    from hermes_cli import kanban_worker_runtime
                    send = kanban_worker_runtime._write_worker_grant
                    def delivered(fd, data):
                        send(fd, data)
                        raise ConnectionError('acknowledgment lost')
                    monkeypatch.setattr(kanban_worker_runtime, '_write_worker_grant', delivered)
                    with pytest.raises(ConnectionError, match='acknowledgment lost'):
                        activate()
                else:
                    activate()
                assert select.select([child.stdout], [], [], 60)[0]
                assert read_frame(child.stdout) == {'type': 'result', 'result': {
                    'final_response': hashlib.sha256(scope['secret'].encode()).hexdigest(), 'session_id': scope['session_id']}}
                assert sentinel.exists() and owner_reclaim_blocked(conn, owner.task.id, releasing=True)
                with pytest.raises(AuthorityRefusal, match='kanban_attempt_consumed'):
                    activate()
                # The submitter remains alive; it is not a substitute for the child's proof.
                with kb.write_txn(conn):
                    conn.execute("UPDATE task_runs SET metadata=json_set(metadata,'$.dispatch_executor.pid',?) WHERE id=?",
                                 (submitter.pid, owner.task.current_run_id))
                stdout, _ = child.communicate(encode_frame({'type': 'finish'}), timeout=10)
                assert child.returncode == 0 and json.loads(stdout) == {'type': 'finished'}
                return
            if case in ('withheld', 'malformed-policy', 'lost-reservation'):
                with pytest.raises(AuthorityRefusal, match='invalid_kanban_executor' if lose_reply else 'kanban_executor_grant_unavailable'):
                    activate()
            if case == 'scope-drift':
                host.add_scope(unit, None)
                host.add_scope(wrong, child.pid)
                host.add_process(child.pid, wrong)
                with pytest.raises(AuthorityRefusal, match='invalid_kanban_executor_scope'):
                    activate()
            submitter.stdin.close()
            submitter.wait(timeout=10)
            if case == 'stale-claim':
                with pytest.raises(AuthorityRefusal, match='stale_kanban_claim'):
                    activate()
            assert not conn.execute("SELECT 1 FROM task_runs WHERE json_type(metadata,'$.dispatch_activation') IS NOT NULL").fetchone()
            assert owner_reclaim_blocked(conn, owner.task.id, crash_sweep=True)
            assert owner_reclaim_blocked(conn, owner.task.id, releasing=True)
            from hermes_cli.kanban_db_dispatch import _record_task_failure, _set_worker_pid, detect_crashed_workers
            monkeypatch.setenv('HERMES_KANBAN_CRASH_GRACE_SECONDS', '0')
            assert detect_crashed_workers(conn, board='owned') == []
            with pytest.raises(kb.LifecycleEvidenceError, match='executor has not exited'):
                kb.block_task(conn, owner.task.id, reason='ambiguous grant', expected_run_id=owner.task.current_run_id)
            _record_task_failure(conn, owner.task.id, 'ambiguous reservation reply', outcome='spawn_failed',
                                 release_claim=True, end_run=True, expected_run_id=owner.task.current_run_id)
            held = kb.get_task(conn, owner.task.id)
            assert (held.status, held.current_run_id, held.claim_lock) == ('running', owner.task.current_run_id, owner.task.claim_lock)
            # Even a bootstrap-shaped input cannot release this guarded candidate's imports.
            child.communicate(encode_frame({'grant': True, 'runtime_identity': hello['runtime_identity']}), timeout=10)
            assert child.returncode != 0 and not sentinel.exists() and not transcript_rows(store, sid)
            assert not owner_reclaim_blocked(conn, owner.task.id, crash_sweep=True)
            assert detect_crashed_workers(conn, board='owned') == [owner.task.id]
            successor = kb.claim_task(conn, owner.task.id)
            assert successor.current_run_id != owner.task.current_run_id
            _set_worker_pid(conn, successor.id, os.getpid(), run_id=successor.current_run_id, claim_lock=successor.claim_lock)
            replacement = prepare_dispatch_attempt(owner.runner, conn, board='owned', claimed=successor)
            assert replacement.attempt_id != attempt.attempt_id
            with pytest.raises(AuthorityRefusal, match='stale_kanban_claim'):
                await admit_dispatch_attempt(attempt)
    finally:
        if child is not None:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)
            for stream in (child.stdin, child.stdout, child.stderr):
                stream.close()
            cleanup_runtime_generation(child._kanban_dispatch[1].root, force=True)
        await owner.close()
