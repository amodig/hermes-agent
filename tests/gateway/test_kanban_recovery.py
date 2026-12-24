"""Guarded dispatch preserves custom board identity and interrupted attempts."""
import shutil
import subprocess
import sys

import pytest

from tests.gateway.fixtures.kanban_owner_probe import run_probe


pytestmark = pytest.mark.platforms('linux')


@pytest.mark.parametrize('mode', ['custom', 'cross_profile', 'restart'])
def test_owner_board_recovery(tmp_path, mode):
    receipt = run_probe(tmp_path, mode)
    if mode == 'restart':
        assert receipt['recovered'] == 'interrupted' and receipt['crash_requeued_once']
    else:
        assert receipt['recovered'] == 'completed' and receipt['board'] == 'done'


@pytest.mark.skipif(shutil.which('strace') is None, reason='requires strace on PATH')
def test_submitter_never_opens_canonical_store_writable(tmp_path):
    from gateway.session_kanban_dispatch import _SUBMITTER
    from hermes_cli.kanban_db_dispatch import KANBAN_WORKER_EXIT_TRAILER

    trace = tmp_path / 'client.strace'
    result = subprocess.run([shutil.which('strace'), '-f', '-e', 'trace=openat', '-o', str(trace),
                             sys.executable, '-I', '-S', '-c', _SUBMITTER, '10', '10', KANBAN_WORKER_EXIT_TRAILER],
                            cwd='/', env={}, input=b'\xff\x00', capture_output=True, timeout=30, check=True)
    assert result.stdout == (KANBAN_WORKER_EXIT_TRAILER + '0\n').encode()
    assert not [line for line in trace.read_text().splitlines() if 'state.db' in line
                and ('O_RDWR' in line or 'O_WRONLY' in line)]
