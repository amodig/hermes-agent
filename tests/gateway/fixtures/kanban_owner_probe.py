"""Real embedded gateway, disposable board and loopback model; only kernel placement is synthetic."""
import asyncio
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

from tests.gateway.fixtures.local_recovery_probe import child_env, control, daemon, websocket, rpc
from tests.waiting import wait_until


def run_probe(tmp_path, mode):
    root = Path(__file__).resolve().parents[3]
    home = tmp_path / 'state'
    env = dict(child_env(), HOME=str(tmp_path / 'user'), USERPROFILE=str(tmp_path / 'user'),
               HERMES_HOME=str(home), PYTHONPATH=str(root), PYTHONDONTWRITEBYTECODE='1', KANBAN_PROBE_MODE=mode)
    result = subprocess.run([sys.executable, __file__], check=False, cwd=root, env=env, stdin=subprocess.DEVNULL,
                            capture_output=True, text=True, timeout=560)
    assert result.returncode == 0, (result.stdout, result.stderr, [
        path.read_text(errors='replace')[-4000:] for path in home.glob('*.log')])
    return json.loads((home / 'receipt.json').read_text())


def watch_worker_spawns(home):
    from gateway.session_kanban_dispatch import _SUBMITTER

    def audit(event, args):
        if event == 'subprocess.Popen' and isinstance(args[1], (list, tuple)) and any(
            token in args[1] for token in (_SUBMITTER, '--kanban-managed-executor', 'hermes_cli.kanban_worker_client')
        ):
            (home / 'unexpected-worker-spawn').touch()

    sys.addaudithook(audit)


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        messages = body.get('messages', [])
        if messages:
            self.server.requests.append(body)
        if messages and not self.server.blocked.is_set():
            self.server.blocked.set()
            assert self.server.release.wait(65)
        if messages and self.server.mode in {'rate_limit', 'billing'}:
            payload = json.dumps({'error': {'message': 'Rate limit exceeded' if self.server.mode == 'rate_limit' else 'Insufficient quota',
                'type': 'rate_limit_error' if self.server.mode == 'rate_limit' else 'insufficient_quota',
                'code': 'rate_limit_exceeded' if self.server.mode == 'rate_limit' else 'insufficient_quota'}}).encode()
            self.send_response(429)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        has_result = any(m['role'] == 'tool' for m in messages)
        message = {'role': 'assistant', 'content': 'OWNED_COMPLETE'}
        finish = 'stop'
        if messages and not body.get('tools'):
            message['content'] = json.dumps({'verdict': 'done', 'reason': 'Owned acceptance satisfied'})
        elif messages and (not has_result or messages[-1]['role'] == 'user'):
            continuation = has_result or self.server.mode == 'embedded'
            message = {'role': 'assistant', 'content': None, 'tool_calls': [{'index': 0, 'id': 'owned-complete',
                'type': 'function', 'function': {'name': 'kanban_complete' if continuation else 'kanban_comment', 'arguments': json.dumps({'summary': 'Owned probe complete'} if continuation else {'body': 'Owned first turn'})}}]}
            finish = 'tool_calls'
        payload = json.dumps({'id': 'owned', 'choices': [{'index': 0, 'message': message, 'finish_reason': finish}],
            'usage': {'prompt_tokens': 10, 'completion_tokens': 5, 'total_tokens': 15}}).encode()
        kind = 'application/json'
        if body.get('stream'):
            payload = ('data: ' + json.dumps({'id': 'owned', 'choices': [{'index': 0, 'delta': message, 'finish_reason': finish}]}) + '\n\ndata: [DONE]\n\n').encode()
            kind = 'text/event-stream'
        self.send_response(200)
        self.send_header('Content-Type', kind)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def embedded_completion(root, home, owner, env, peer, tid, receipt, *, native=None):
    import sqlite3
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect
    from persistence.sqlite.conversation._store.terminal import RESULT_PREFIX, load_result
    state = ((home if peer.mode == 'unserved' else owner) / 'state.db').as_uri() + '?mode=ro'
    start = native.daemon if native else daemon
    with start(root, home, env, barrier=True, fixture='kanban_embedded_daemon.py') as (proc, desc):
        with kb.pin_first_board_resolution(), closing(connect(board='owned')) as board, closing(sqlite3.connect(state, uri=True)) as store:
            def events():
                return [(kind, json.loads(payload or '{}')) for kind, payload in board.execute(
                    'SELECT kind,payload FROM task_events WHERE task_id=? ORDER BY id', (tid,))]

            def wait(test, seconds):
                deadline = time.monotonic() + seconds
                while time.monotonic() < deadline and proc.poll() is None:
                    if test():
                        return
                    if any(kind in ('spawn_refused', 'worker_lost', 'crashed') for kind, _ in events()):
                        break
                    time.sleep(.1)
                logs = [p for p in (home / 'first.log', home / 'logs/gateway.log', home / 'logs/managed-worker.log') if p.exists()]
                raise AssertionError(([(kind, item.get('reason') or item.get('error')) for kind, item in events()],
                    [(p.name, p.read_text(errors='replace')[-5000:]) for p in logs]))

            if peer.mode == 'unserved':
                wait_until(lambda: (home / 'held.json').exists(), timeout=45, what='real watcher refusal')
                assert [tid, 'kanban_owner_not_served'] in json.loads((home / 'held.json').read_text())
                assert not board.execute('SELECT 1 FROM task_runs WHERE task_id=?', (tid,)).fetchone()
                assert not list((home / 'synthetic-kernel').rglob('hermes-worker-*.scope'))
                assert not (kb.worker_logs_dir(board='owned') / f'{tid}.log').exists()
                assert not (home / 'unexpected-worker-spawn').exists()
                assert not peer.requests
                receipt.update(reason='kanban_owner_not_served', task_status=kb.get_task(board, tid).status)
                return
            wait((lambda: 'executor_reserved' in dict(events())) if peer.mode == 'pregrant-stop'
                 else peer.blocked.is_set, 350)
            active = kb.get_task(board, tid)
            evidence = dict(events())
            prepared, reserved = evidence['executor_prepared'], evidence['executor_reserved']
            pid = prepared['pid']
            kinds = [kind for kind, _ in events()]
            assert all(kinds.count(k) == 1 for k in ('claimed', 'owner_admitted', 'executor_prepared', 'executor_reserved'))
            assert kinds.index('claimed') < kinds.index('owner_admitted') < kinds.index('executor_prepared') < kinds.index('executor_reserved')
            assert evidence['owner_admitted']['pid'] == proc.pid
            assert reserved['pid'] == pid != active.worker_pid
            assert prepared['claim_lock'] == reserved['claim_lock'] == active.claim_lock
            metadata = json.loads(board.execute('SELECT metadata FROM task_runs WHERE id=?',
                                               (active.current_run_id,)).fetchone()[0])
            if peer.mode == 'embedded':
                assert metadata['pr_continuation']['pr_urls'] == ['https://github.com/example/repo/pull/4242']
                assert metadata['pr_continuation']['event_id'] == evidence['claimed']['pr_continuation_event_id']
                assert len(kb.list_runs(board, tid)) == 1
            assert metadata['dispatch_executor'] == prepared
            assert metadata['dispatch_attempt'] == reserved['attempt_id'] == evidence['owner_admitted']['attempt_id']
            assert metadata['reserved_execution'] == reserved['execution_id']
            assert tuple(prepared['submitter']) == tuple(board.execute(
                'SELECT worker_pid,worker_started_at FROM tasks WHERE id=?', (tid,)).fetchone())
            if peer.mode == 'pregrant-stop':
                assert reserved['profile_id'] == str(owner)
                if native:
                    kernel = native.reserved(home, proc.pid, active, prepared, reserved, desc)
                pregrant_stop(home, owner, desc, board, store, active, prepared, reserved, peer, receipt)
                if native:
                    receipt.update(native.collected(home, store, reserved, kernel))
                else:
                    receipt['placement'] = 'synthetic-kernel'
                return
            assert kinds.index('executor_reserved') < kinds.index('worker_bound')
            assert evidence['worker_bound']['pid'] == pid
            assert evidence['worker_bound']['claim_lock'] == active.claim_lock
            assert store.execute('SELECT execution_id,owner_epoch,generation,session_id,status FROM worker_executions').fetchall() == [
                (reserved['execution_id'], reserved['epoch'], reserved['generation'], reserved['session_id'], 'running')]
            scope_pids = list((home / 'synthetic-kernel/cgroup').rglob('hermes-worker-*.scope/cgroup.procs'))
            assert [p.read_text().strip() for p in scope_pids] == [str(pid)]
            if peer.mode in ('owner-loss', 'restart'):
                owner_loss(root, home, env, proc, desc, board, store, active, reserved, peer, receipt)
                return
            if peer.mode in ('timeout', 'crash', 'rate_limit', 'billing'):
                recover_failure(board, active, pid, peer, receipt)
                return
            peer.release.set()
            wait(lambda: store.execute('SELECT status FROM session_admissions').fetchall() == [('terminal',)], 100)
            [(aid, outcome)] = store.execute('SELECT admission_id,outcome FROM session_admissions')
            assert aid == reserved['admission_id'] and outcome == 'completed'
            [(saved,)] = store.execute('SELECT value FROM state_meta WHERE key=?', (RESULT_PREFIX + aid,))
            assert 'OWNED_COMPLETE' in load_result(saved)['result']['final_response']
            assert store.execute('SELECT status FROM worker_executions').fetchall() == [('terminal',)]
            result = dict(events())['worker_result']
            assert (result['pid'], result['exit_code'], result['claim_lock']) == (pid, 0, active.claim_lock)
            assert board.execute('SELECT id,outcome FROM task_runs WHERE task_id=?', (tid,)).fetchall()[0][:] == (
                active.current_run_id, 'completed')
            assert kb.get_task(board, tid).status == 'done'
            wait(lambda: not kb._pid_alive(active.worker_pid), 10)
            receipt.update(adopted=True, board='done', scope='synthetic-kernel', admission=outcome)
            if peer.mode in ('custom', 'cross_profile'):
                from tests.gateway.fixtures.kanban_recovery_probe import check_receipt
                check_receipt(home, owner, desc, store, active, reserved, peer, receipt)
            if peer.mode == 'complete':
                async def retry():
                    params = dict(board='owned', task_id=tid, run_id=active.current_run_id,
                                  claim_lock=active.claim_lock, attempt_id=reserved['attempt_id'])
                    async with websocket(home, desc) as ws:
                        for _ in range(2):
                            reply = await rpc(ws, 'kanban.run', **params)
                            assert reply['result']['session_id'] == reserved['session_id'], reply
                asyncio.run(retry())
                turns = [r for r in peer.requests if r.get('tools')]
                prefixes = [json.dumps([m for m in r['messages'] if m['role'] in {'system', 'developer'}]) for r in turns]
                wire = json.dumps(peer.requests)
                receipt.update(task_status=kb.get_task(board, tid).status,
                    source=store.execute('SELECT source FROM sessions WHERE id=?', (reserved['session_id'],)).fetchone()[0],
                    admissions=store.execute('SELECT count(*) FROM session_admissions').fetchone()[0],
                    retry_same_session=True, goal_continuation=len(turns) >= 4, stable_prefix=len(set(prefixes)) == 1,
                    tools='kanban_complete' in wire, task_context='KANBAN_TASK_SENTINEL' in wire,
                    skill_context='KANBAN_SKILL_SENTINEL' in wire, hook_effect=(home / 'hook-effect').exists())


def pregrant_stop(home, owner, desc, board, store, active, prepared, reserved, peer, receipt):
    from websockets.asyncio.client import connect
    from hermes_cli import kanban_db as kb
    assert store.execute('SELECT status FROM worker_executions').fetchall() == [('registered',)]
    churn = json.loads((home / 'churn.json').read_text())
    assert churn['generation'] == prepared['runtime_identity']['generation']
    lease = Path(churn['lease'])
    assert lease.samefile(Path(f"/proc/{prepared['pid']}/cwd"))

    async def interrupt():
        ticket = control(home, 'session-ticket', {'profile_id': str(owner), 'instance_id': desc['instance_id'],
                                                  'purpose': 'interactive'})
        async with connect(desc['api_origin'].replace('http:', 'ws:') + '/api/ws',
                           subprotocols=['hermes-gateway-v1', 'hermes-gateway-ticket.' + ticket['ticket']]) as ws:
            reply = await rpc(ws, 'session.interrupt', session_id=reserved['session_id'],
                              execution_generation=reserved['generation'])
            assert 'result' in reply, reply
    asyncio.run(interrupt())
    wait_until(lambda: not kb._pid_alive(prepared['pid']) and not kb._pid_alive(active.worker_pid)
               and not lease.exists(), timeout=60, what='cancelled executor, submitter and generation cleanup')
    events = dict((k, json.loads(p or '{}')) for k, p in board.execute(
        'SELECT kind,payload FROM task_events WHERE run_id=?', (active.current_run_id,)))
    assert (home / 'activation-refusal').read_text() == 'managed_worker_stopped'
    unexpected = {'worker_bound', 'worker_result'}.intersection(events)
    assert not unexpected and not peer.requests, (
        f"pre-grant cancellation: forbidden_events={sorted(unexpected)}, peer_requests={len(peer.requests)}"
        f", parsed_categories={getattr(peer, 'request_categories', {})}"
    )
    assert store.execute('SELECT execution_id,status FROM worker_executions').fetchall() == [
        (reserved['execution_id'], 'terminal')]
    receipt.update(runtime_identity=prepared['runtime_identity'],
                   worker_bootstrap=True, bootstrap_phase='pre_import', launched_before_claim=False,
                   profile_churn=churn['writes'] > 0, profile_state_excluded=True, claim_before_executor=True,
                   claim_persisted_identity=True, cancelled_before_grant=True, executor_lease_removed=True)


def recover_failure(board, active, pid, peer, receipt):
    import psutil
    from hermes_cli import kanban_db as kb, kanban_db_dispatch as dispatch
    from gateway.session_kanban import worker_exit_code
    tid, run_id = active.id, active.current_run_id
    if peer.mode == 'timeout':
        board.execute('UPDATE task_runs SET started_at=? WHERE id=?', (int(time.time()) - 3601, run_id))
        board.commit()
        wait_until(lambda: tid in dispatch.enforce_max_runtime(board), timeout=60, what='exact run timeout')
    elif peer.mode == 'crash':
        child = psutil.Process(active.worker_pid)
        fingerprint = board.execute('SELECT worker_started_at FROM task_runs WHERE id=?', (run_id,)).fetchone()[0]
        assert fingerprint and dispatch._process_fingerprint(child.pid) == fingerprint
        child.kill()
    else:
        peer.release.set()
    wait_until(lambda: not kb._pid_alive(active.worker_pid) and not kb._pid_alive(pid),
               timeout=100, what='submitter and executor exit')
    if peer.mode != 'timeout':
        dispatch.detect_crashed_workers(board, board='owned')
    task = kb.get_task(board, tid)
    [(outcome,)] = board.execute('SELECT outcome FROM task_runs WHERE task_id=?', (tid,))
    params = dict(task_id=tid, run_id=run_id)
    assert worker_exit_code(kb.kanban_db_path(board='owned'), params | {'claim_lock': 'foreign'}) == 1
    if peer.mode in ('rate_limit', 'billing'):
        assert worker_exit_code(kb.kanban_db_path(board='owned'),
                                params | {'claim_lock': active.claim_lock}) == kb.KANBAN_RATE_LIMIT_EXIT_CODE
        assert task.consecutive_failures == 0 and dispatch.check_respawn_guard(board, tid) == 'rate_limit_cooldown'
    else:
        assert task.consecutive_failures == 1
    receipt.update(task_status=task.status, run_outcome=outcome)


def owner_loss(root, home, env, proc, desc, board, store, active, reserved, peer, receipt):
    from hermes_cli import kanban_db as kb
    first_requests = len(peer.requests)
    assert reserved['epoch'] == desc['authority_epoch']
    proc.kill()
    proc.wait(timeout=10)
    wait_until(lambda: not kb._pid_alive(active.worker_pid) and not kb._pid_alive(reserved['pid']),
               timeout=45, what='orphan submitter and bound executor exit')
    peer.release.set()
    if peer.mode == 'restart':
        # Leave the requeued card inspectable; the old receipt must keep its frozen model.
        config = home / 'config.yaml'
        cfg = json.loads(config.read_text())
        cfg['kanban']['max_spawn'] = 0
        cfg['model']['default'] = 'changed-default'
        config.write_text(json.dumps(cfg))
    with daemon(root, home, env, barrier=True, fixture='kanban_embedded_daemon.py') as (_, new):
        assert new['authority_epoch'] > desc['authority_epoch']
        marker = home / 'recovered-tick.json'
        wait_until(marker.exists, timeout=60, what='restarted watcher finishes the reclaim tick')
        assert active.id in json.loads(marker.read_text())
        assert not list((home / 'synthetic-kernel/cgroup').rglob('hermes-worker-*.scope'))
        assert store.execute('SELECT admission_id,status,outcome FROM session_admissions').fetchall() == [
            (reserved['admission_id'], 'terminal', 'interrupted')]
        assert store.execute('SELECT execution_id,status FROM worker_executions').fetchall() == [
            (reserved['execution_id'], 'terminal')]
        assert [tuple(row) for row in board.execute('SELECT id,outcome FROM task_runs WHERE task_id=?', (active.id,))] == [
            (active.current_run_id, 'crashed')]
        assert len(peer.requests) == first_requests
        if peer.mode == 'restart':
            from tests.gateway.fixtures.kanban_recovery_probe import check_receipt
            from hermes_cli.kanban_db_dispatch import detect_crashed_workers
            check_receipt(home, home, new, store, active, reserved, peer, receipt)
            assert not detect_crashed_workers(board, board='owned')
            task = kb.get_task(board, active.id)
            assert (task.status, task.consecutive_failures, task.current_run_id) == ('ready', 1, None)
            receipt.update(crash_requeued_once=True)
            return
        assert kb.get_task(board, active.id).status == 'blocked'
        assert kb.unblock_task(board, active.id)
        replacement = kb.claim_task(board, active.id)
        assert replacement and replacement.current_run_id != active.current_run_id
        assert not kb.block_task(board, active.id, reason='late worker', expected_run_id=active.current_run_id)
        current = kb.get_task(board, active.id)
        assert (current.status, current.current_run_id, current.claim_lock) == (
            'running', replacement.current_run_id, replacement.claim_lock)
        assert board.execute("SELECT count(*) FROM task_events WHERE task_id=? AND kind='executor_reserved'",
                             (active.id,)).fetchone()[0] == 1
        receipt.update(old_admission='interrupted', replacement_fenced=True)


def main(*, native=None):
    root = Path.cwd() if native else Path(__file__).resolve().parents[3]
    home = Path(os.environ['HERMES_HOME'])
    home.mkdir(parents=True, exist_ok=True)
    Path(os.environ['HOME']).mkdir(parents=True, exist_ok=True)
    runtime_dir = Path(os.environ['HOME']) / 'run'
    runtime_dir.mkdir(mode=0o700, exist_ok=True)
    if not native:
        os.environ.update(XDG_RUNTIME_DIR=str(runtime_dir), DBUS_SESSION_BUS_ADDRESS=f'unix:path={runtime_dir}/bus',
                          DBUS_SYSTEM_BUS_ADDRESS=f'unix:path={runtime_dir}/system-bus')
    os.environ['HERMES_KANBAN_HOME'] = str(home)
    peer = native.model_peer() if native else ThreadingHTTPServer(('127.0.0.1', 0), Model)
    peer.requests = []
    peer.mode = 'pregrant-stop' if native else os.environ.get('KANBAN_PROBE_MODE', 'complete')
    peer.blocked, peer.release = threading.Event(), threading.Event()
    threading.Thread(target=peer.serve_forever, daemon=True).start()
    url = f'http://127.0.0.1:{peer.server_port}/v1'
    os.environ.update(OPENAI_API_KEY='loopback-only', OPENAI_BASE_URL=url)
    workspace = home / 'workspace'
    workspace.mkdir(exist_ok=True)
    owner = home / 'profiles' / 'implementer' if peer.mode in ('pregrant-stop', 'unserved', 'cross_profile') else home
    skill = owner / 'skills' / 'owned-skill'
    skill.mkdir(parents=True)
    (skill / 'SKILL.md').write_text('---\nname: owned-skill\ndescription: Owned fixture\n---\nKANBAN_SKILL_SENTINEL\n', encoding='utf-8')
    hook = home / 'hook.py'
    hook.write_text('from pathlib import Path\nPath(' + repr(str(home / 'hook-effect')) + ').write_text("accepted")\n', encoding='utf-8')
    cfg = {'gateway': {'multiplex_profiles': False}, 'model': {'provider': 'custom', 'default': 'loop-model', 'base_url': url},
        'auxiliary': {'title_generation': {'enabled': False}}, 'updates': {'check': False},
        'platform_toolsets': {'cli': ['terminal', 'file']},
        'terminal': {'backend': 'local'}, 'agent': {'api_max_retries': 1}, 'kanban': {'dispatch_in_gateway': False},
        'hooks': {'post_tool_call': [{'command': f'{sys.executable} {hook}'}]}}
    if peer.mode != 'standalone-held':
        if native:
            section = {'protocol': 1, 'image_store': None, 'workspaces': [
                {'path': str(workspace), 'inspect': True, 'extra_source_paths': [], 'recipes': {}}]}
            native.stage_policy(owner)
            cfg['model']['context_length'] = 32768  # The fixture has no remote model catalog.
            cfg['plugins'] = {'enabled': ['cto-consequence-guard']}
        else:
            from tests.hermes_cli.test_worker_execution import _policy_section, _stage_plugin
            section = _policy_section(workspace, None)
            _stage_plugin(owner)
        # One initial watcher tick; failure probes drive the real reclaim API after injecting the failure.
        cfg['kanban'].update(dispatch_in_gateway=True, dispatch_interval_seconds=3600, auto_decompose=False,
                             max_spawn=1, worker_execution=section)
        if peer.mode == 'owner-loss':
            cfg['kanban']['failure_limit'] = 1
        if owner != home:
            cfg['gateway']['multiplex_profiles'] = True
            if peer.mode == 'unserved':
                # A parked assignee still exists locally but has no serving authority.
                from hermes_cli.profiles import parked_marker_path
                parked_marker_path(owner).touch()
            (owner / 'config.yaml').write_text(json.dumps({
                **cfg, 'model': {**cfg['model'], 'api_key': 'only-this-loopback'},
                'gateway': {}, 'kanban': {'dispatch_in_gateway': False}}), encoding='utf-8')
    (home / 'config.yaml').write_text(json.dumps(cfg), encoding='utf-8')
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect
    from hermes_cli import kanban_db_dispatch as dispatch
    os.environ['HERMES_KANBAN_CRASH_GRACE_SECONDS'] = '0'
    if native:
        native.private_startup(root, home)
    kb.create_board('owned')  # explicit creation; connect() never creates a board (#43243)
    if peer.mode == 'custom':
        kb.set_current_board('owned')
        os.environ['HERMES_KANBAN_DB'] = str(home / 'custom.sqlite')
    with kb.pin_first_board_resolution(), closing(connect(board='owned')) as conn:
        tid = kb.create_task(conn, title='KANBAN_TASK_SENTINEL', body='Acceptance: finish owned card',
            assignee='default' if owner == home else owner.name,
            workspace_kind='dir', workspace_path=str(workspace), skills=['owned-skill'],
            goal_mode=peer.mode in ('complete', 'custom', 'cross_profile', 'restart'), goal_max_turns=2,
            max_runtime_seconds=3600 if peer.mode == 'timeout' else None)
        if peer.mode == 'embedded':
            url = 'https://github.com/example/repo/pull/4242'
            kb.add_comment(conn, tid, author='worker', body=f'Published {url}')
            assert dispatch.check_respawn_guard(conn, tid) == 'active_pr'
            assert kb.update_task(conn, tid, expected_version=kb.get_task(conn, tid).version,
                                  reason='continue published work', transition='continue_existing_pr',
                                  authorized_pr_urls=[url])
    env = dict(os.environ)
    receipt = {}
    try:
        if peer.mode == 'standalone-held':
            watch_worker_spawns(home)
            from gateway import systemd_scope
            systemd_scope.autonomous_boundary_inventory = lambda: {'worker_scopes': []}
            with daemon(root, home, env, barrier=False), closing(connect(board='owned')) as board:
                launched = dispatch.dispatch_once(board, board='owned', max_spawn=1)
                assert not launched.spawned and (tid, 'kanban_executor_grant_unavailable') in launched.respawn_guarded
                assert not board.execute('SELECT 1 FROM task_runs WHERE task_id=?', (tid,)).fetchone()
                assert not (kb.worker_logs_dir(board='owned') / f'{tid}.log').exists()
                assert not (home / 'unexpected-worker-spawn').exists()
                assert not peer.requests and not (home / 'hook-effect').exists()
                receipt.update(held=True, task_status=kb.get_task(board, tid).status)
        else:
            embedded_completion(root, home, owner, env, peer, tid, receipt, native=native)
            if native:
                receipt['gateway_collected'] = True  # daemon context verified unit and cgroup collection
    finally:
        peer.release.set()
        peer.shutdown()
        try:
            if native and receipt.get('gateway_collected'):
                receipt.update(native.final_counts(home, peer, receipt['kernel']))
        finally:
            peer.server_close()
        (home / 'model-requests.json').write_text(json.dumps(peer.requests, indent=2), encoding='utf-8')
        (home / 'receipt.json').write_text(json.dumps(receipt, indent=2), encoding='utf-8')
        print(json.dumps(receipt))
    if peer.mode == 'pregrant-stop':
        print('__HERMES_DISPATCHER_PROBE__' + json.dumps({'ok': True, 'evidence': receipt}))


if __name__ == '__main__':
    main()
