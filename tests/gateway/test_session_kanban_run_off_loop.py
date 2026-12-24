"""Private admission’s claim check and owner_admitted marker run off the owner loop (B1-26): the
Kanban DB is the cross-profile dispatch bus (busy_timeout up to 120 s), so a dispatcher holding
its writer must not freeze every session on the loop. Real Kanban SQLite, a real held writer."""
import asyncio
from itertools import pairwise
from contextlib import closing
import sqlite3
import threading
import time
from tests.gateway.test_kanban_finite_admission import kanban_owner

HOLD_S = 3.0


# health: allow F811 -- pytest injects kanban_owner by imported fixture name
def test_private_kanban_write_never_blocks_the_loop(kanban_owner):
    from gateway.session_kanban_dispatch import admit_dispatch_attempt
    from hermes_cli.kanban_db_connect import connect
    owner = kanban_owner({'model': {'default': 'loop-model', 'provider': 'custom'}})
    attempt = owner.prepare()
    with closing(connect(board='owned')) as conn:
        board_db = conn.execute('PRAGMA database_list').fetchone()[2]
    task_id = owner.task.id
    held = threading.Event()

    def dispatcher_holds_the_bus():
        rival = sqlite3.connect(board_db, isolation_level=None)
        rival.execute('BEGIN IMMEDIATE')
        held.set()
        time.sleep(HOLD_S)  # health: allow HX013 -- the held writer's duration IS the behaviour under test
        rival.execute('ROLLBACK')
        rival.close()

    async def scenario():
        writer = threading.Thread(target=dispatcher_holds_the_bus, daemon=True)
        writer.start()
        assert await asyncio.to_thread(held.wait, 10)
        ticks = []

        async def ticker():
            while True:
                ticks.append(time.monotonic())
                await asyncio.sleep(.05)  # health: allow HX013 -- the loop heartbeat probe; its gaps are the measurement
        beat = asyncio.create_task(ticker())
        try:
            async with asyncio.timeout(30):
                await admit_dispatch_attempt(attempt)
        finally:
            beat.cancel()
            await owner.close()
        ticks.append(time.monotonic())  # a loop blocked from the first tick still yields one gap
        await asyncio.to_thread(writer.join, 10)
        return max(b - a for a, b in pairwise(ticks))
    gap = asyncio.run(scenario())
    with closing(connect(board='owned')) as conn:
        assert conn.execute("SELECT count(*) FROM task_events WHERE task_id=? AND kind='owner_admitted'", (task_id,)).fetchone()[0] == 1
    assert gap < HOLD_S / 2, f'the owner loop stalled {gap:.2f}s behind a held Kanban writer'
