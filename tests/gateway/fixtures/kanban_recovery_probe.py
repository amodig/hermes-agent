"""Receipt recovery for the real embedded owner exercised by kanban_owner_probe."""
import asyncio
import json
from contextlib import closing
import sqlite3

from websockets.asyncio.client import connect

from tests.gateway.fixtures.local_recovery_probe import control, rpc


def check_receipt(home, owner, desc, store, active, reserved, peer, receipt):
    from hermes_cli import kanban_db as kb
    sid = reserved['session_id']
    db = home / 'custom.sqlite' if peer.mode == 'custom' else kb.kanban_db_path('owned')
    params = dict(board='owned', task_id=active.id, run_id=active.current_run_id,
                  claim_lock=active.claim_lock, attempt_id=reserved['attempt_id'], db=str(db.resolve(strict=True)))
    assert reserved['profile_id'] == str(owner)
    if owner != home:
        with closing(sqlite3.connect((home / 'state.db').as_uri() + '?mode=ro', uri=True)) as launch:
            assert not launch.execute('SELECT 1 FROM sessions WHERE id=?', (sid,)).fetchone()
    frozen = json.loads(store.execute('SELECT value FROM state_meta WHERE key=?',
                                      ('gateway.local_policy.v1:' + sid,)).fetchone()[0])['policy']
    assert frozen['model'] == peer.requests[0]['model'] == 'loop-model'
    context = json.loads(frozen['kanban_json'])
    assert all(context[k] == v for k, v in params.items())

    async def retry():
        ticket = control(home, 'session-ticket', {'profile_id': str(owner), 'instance_id': desc['instance_id'],
                                                  'purpose': 'interactive'})
        async with connect(desc['api_origin'].replace('http:', 'ws:') + '/api/ws',
                           subprotocols=['hermes-gateway-v1', 'hermes-gateway-ticket.' + ticket['ticket']]) as ws:
            answer = await rpc(ws, 'kanban.run', **params)
            assert answer['result']['session_id'] == sid
            value = answer['result']['receipt']
            assert value['admission_id'] == reserved['admission_id'] and value['status'] == 'terminal'
            for changed in ({'board': 'foreign'}, {'claim_lock': 'forged'}, {'db': str(home / 'other.sqlite')},
                            {'run_id': active.current_run_id + 1}, {'attempt_id': 'forged'}):
                assert 'error' in await rpc(ws, 'kanban.run', **(params | changed))
            return value['outcome']

    receipt['recovered'] = asyncio.run(retry())
    assert store.execute('SELECT count(*) FROM session_admissions').fetchone()[0] == 1
    assert not (home / 'other.sqlite').exists()
