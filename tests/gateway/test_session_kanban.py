"""Task claims, not caller-supplied launch policy, authorize Kanban execution."""
import json

import pytest
from tests.gateway.test_kanban_finite_admission import kanban_owner



@pytest.mark.parametrize('overrides, model, provider, reasoning', [
    ({'model_override': 'glm-5', 'provider_override': 'openrouter', 'reasoning_effort': 'high'}, 'glm-5', 'openrouter', 'high'),
    ({'reasoning_effort': 'high'}, 'loop-model', 'custom', 'high'),
    ({'reasoning_effort': 'none'}, 'loop-model', 'custom', None),
    ({}, 'loop-model', 'custom', 'low'),
])
def test_claim_freezes_task_policy_and_rejects_forgery(tmp_path, monkeypatch, overrides, model, provider, reasoning):
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect
    from persistence.core.errors import AuthorityRefusal
    monkeypatch.setenv('HERMES_KANBAN_HOME', str(tmp_path))
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    monkeypatch.setenv('HOME', str(tmp_path / 'home'))
    monkeypatch.delenv('HERMES_KANBAN_DB', raising=False)
    monkeypatch.delenv('HERMES_DELEGATED_CHILD', raising=False)
    monkeypatch.setattr('hermes_cli.profiles.resolve_profile_env', lambda name: str(tmp_path) if name == 'default' else str(tmp_path / name))
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    (workspace / 'pyproject.toml').write_text('[project]\nname = "task"\n', encoding='utf-8')
    from contextlib import closing
    kb.create_board('owned')  # explicit creation; connect() never creates a board (#43243)
    with closing(connect(board='owned')) as conn:
        task_id = kb.create_task(conn, title='Owned acceptance', body='Goal criteria', assignee='default',
            workspace_kind='dir', workspace_path=str(workspace), skills=['owned-skill'], goal_mode=True,
            goal_max_turns=3, **overrides)
        kb.recompute_ready(conn)
        task = kb.claim_task(conn, task_id)
    params = dict(board='owned', task_id=task.id, run_id=task.current_run_id, claim_lock=task.claim_lock)
    from gateway.session_kanban import build_kanban_policy
    config = {'model': {'default': 'loop-model', 'provider': 'custom'}, 'platform_toolsets': {'cli': ['terminal', 'file']},
              'agent': {'coding_context': 'focus', 'reasoning_effort': 'medium',
                        'reasoning_overrides': {'loop-model': 'low', 'glm-5': 'low'}}}  # the worktree must not collapse a worker into the coding posture
    with closing(connect(board='owned')) as conn:
        policy, _secrets = build_kanban_policy(conn, params, config, profile_home=tmp_path)
    context = json.loads(policy.kanban_json)
    assert policy.source == 'kanban' and policy.cwd == str(workspace)
    assert (policy.model, policy.provider) == (model, provider)
    assert policy.reasoning_config == ({'enabled': False} if reasoning is None else
                                       {'enabled': True, 'effort': reasoning})
    assert {'kanban', 'terminal', 'file'} <= set(policy.toolsets)
    assert context['task_id'] == task.id and context['run_id'] == task.current_run_id
    assert context['board'] == 'owned' and context['claim_lock'] == task.claim_lock
    assert context['skills'] == ['owned-skill'] and context['goal_mode'] and context['goal_max_turns'] == 3
    assert context['accept_hooks'] is True and 'Goal criteria' in context['goal_text']
    with closing(connect(board='owned')) as conn:
        for changed in ({'run_id': task.current_run_id + 1}, {'board': 'foreign'}, {'claim_lock': 'forged'}, {'cwd': '/tmp'}):
            with pytest.raises(AuthorityRefusal):
                build_kanban_policy(conn, params | changed, config, profile_home=tmp_path)
    from gateway.session_policy import build_policy
    with pytest.raises(AuthorityRefusal, match='invalid_params'):
        build_policy({'source': 'kanban', 'cwd': str(workspace)}, config)


def test_standalone_dispatch_is_held(tmp_path):
    from tests.gateway.fixtures.kanban_owner_probe import run_probe
    assert run_probe(tmp_path, 'standalone-held') == {'held': True, 'task_status': 'ready'}


@pytest.mark.platforms('linux')
@pytest.mark.parametrize('mode', ['complete', 'crash'])
def test_real_dispatcher_lifecycle(tmp_path, mode):
    from tests.gateway.fixtures.kanban_owner_probe import run_probe
    receipt = run_probe(tmp_path, mode)
    if mode == 'complete':
        assert receipt['task_status'] == 'done' and receipt['source'] == 'kanban'
        assert receipt['tools'] and receipt['task_context'] and receipt['skill_context'] and receipt['hook_effect']
        assert receipt['admissions'] == 1 and receipt['retry_same_session']
        assert receipt['goal_continuation'] and receipt['stable_prefix']
    else:
        assert receipt['task_status'] == 'ready'
        assert receipt['run_outcome'] == 'crashed'


@pytest.mark.platforms('linux')
def test_embedded_dispatch_completion(tmp_path):
    from tests.gateway.fixtures.kanban_owner_probe import run_probe
    assert run_probe(tmp_path, 'embedded') == {
        'adopted': True, 'board': 'done', 'scope': 'synthetic-kernel', 'admission': 'completed'}


def test_late_launcher_cannot_stamp_replacement_claim(tmp_path, monkeypatch):
    from contextlib import closing
    from hermes_cli import kanban_db as kb, kanban_db_dispatch as dispatch
    from hermes_cli.kanban_db_connect import connect
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    monkeypatch.setenv('HERMES_KANBAN_HOME', str(tmp_path))
    monkeypatch.delenv('HERMES_KANBAN_DB', raising=False)
    monkeypatch.delenv('HERMES_DELEGATED_CHILD', raising=False)
    kb.create_board('owned')  # explicit creation; connect() never creates a board (#43243)
    with closing(connect(board='owned')) as conn:
        tid = kb.create_task(conn, title='Owned race', assignee='default')
        old = kb.claim_task(conn, tid)
        kb.block_task(conn, tid, reason='replace claim', expected_run_id=old.current_run_id)
        kb.unblock_task(conn, tid)
        new = kb.claim_task(conn, tid)
        dispatch._set_worker_pid(conn, tid, 424242, run_id=old.current_run_id, claim_lock=old.claim_lock)
        assert kb.get_task(conn, tid).worker_pid is None
        assert conn.execute('SELECT worker_pid FROM task_runs WHERE id=?', (new.current_run_id,)).fetchone()[0] is None


# health: allow F811 -- pytest injects kanban_owner by imported fixture name
def test_claim_reclaimed_before_admission_marker_is_refused(kanban_owner):
    import asyncio
    from contextlib import closing
    from gateway.session_kanban_dispatch import admit_dispatch_attempt
    from hermes_cli.kanban_db_connect import connect
    from hermes_cli import kanban_db as kb
    from persistence.core.errors import AuthorityRefusal

    owner = kanban_owner({'model': {'default': 'loop-model', 'provider': 'custom'}})
    attempt = owner.prepare()
    with closing(connect(board='owned')) as conn:
        kb.block_task(conn, owner.task.id, reason='replace claim', expected_run_id=owner.task.current_run_id)
        kb.unblock_task(conn, owner.task.id)
        assert kb.claim_task(conn, owner.task.id).current_run_id != owner.task.current_run_id

    async def scenario():
        try:
            with pytest.raises(AuthorityRefusal, match='stale_kanban_claim'):
                await admit_dispatch_attempt(attempt)
            with closing(connect(board='owned')) as conn:
                assert not conn.execute("SELECT 1 FROM task_events WHERE kind='owner_admitted'").fetchone()
        finally:
            await owner.close()

    asyncio.run(scenario())
