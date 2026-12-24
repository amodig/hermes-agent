"""Recovery and unserved-profile controls for the guarded, embedded dispatcher."""
import pytest

from tests.gateway.fixtures.kanban_owner_probe import run_probe


pytestmark = pytest.mark.platforms('linux')


def test_abrupt_owner_loss_and_stale_release(tmp_path):
    assert run_probe(tmp_path, 'owner-loss') == {'old_admission': 'interrupted', 'replacement_fenced': True}


def test_unserved_profile_stays_unclaimed(tmp_path):
    assert run_probe(tmp_path, 'unserved') == {'reason': 'kanban_owner_not_served', 'task_status': 'ready'}
