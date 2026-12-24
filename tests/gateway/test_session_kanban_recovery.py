"""Guarded dispatcher recovery scenarios, timed separately from completion."""

import pytest

from tests.gateway.fixtures.kanban_owner_probe import run_probe


@pytest.mark.platforms('linux')
@pytest.mark.parametrize('mode, outcome', [
    ('timeout', 'timed_out'),
    ('rate_limit', 'rate_limited'),
    ('billing', 'rate_limited'),
])
def test_real_dispatcher_recovery(tmp_path, mode, outcome):
    receipt = run_probe(tmp_path, mode)
    assert receipt['task_status'] == 'ready'
    assert receipt['run_outcome'] == outcome
