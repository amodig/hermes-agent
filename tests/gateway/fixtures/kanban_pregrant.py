"""Observe real materialization under profile churn and pause before the real grant."""
import json
import mmap
from pathlib import Path
import sys
import threading
import uuid


def observe_preparation(home, wait_until):
    from gateway import session_kanban_dispatch as handoff
    from hermes_cli import kanban_runtime_generation as generations
    from persistence.core.errors import AuthorityRefusal
    prepare = generations.prepare_runtime_generation
    activate = handoff.activate_dispatch_executor

    def churn_while_preparing(*args, **kwargs):
        owner = Path(kwargs['profile_home'])
        assert owner.parent == home / 'profiles'
        marker = uuid.uuid4().hex.encode()
        sentinels = []
        for profile in (home, owner):
            directory = profile / 'sessions'
            directory.mkdir(exist_ok=True)
            sentinels.extend((directory / 'issue22-churn.sentinel', profile / 'credentials.sentinel'))
            sys.path.append(str(profile))  # Both mutable profiles are real import-root candidates.
        stop = threading.Event()
        writes = 0

        def mutate():
            nonlocal writes
            while not stop.is_set():
                for path in sentinels:
                    path.write_bytes(marker + str(writes).encode())
                writes += 1
                stop.wait(.005)

        thread = threading.Thread(target=mutate)
        thread.start()
        try:
            wait_until(lambda: writes > 0, what='private profile churn')
            before = writes
            generation = prepare(*args, **kwargs)
        finally:
            stop.set()
            thread.join()
            for profile in (home, owner):
                sys.path.remove(str(profile))
        assert writes > before
        names = {p.name for p in sentinels}
        for path in generation.root.rglob('*'):
            assert path.name not in names
            if path.is_file() and path.stat().st_size:
                with path.open('rb') as stream, mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ) as data:
                    assert data.find(marker) == -1, f'profile bytes leaked into {path.relative_to(generation.root)}'
        (home / 'churn.json').write_text(json.dumps({'lease': str(generation.root),
            'generation': generation.identity.generation, 'writes': writes - before}))
        return generation

    def await_operator_stop(*args, worker, **kwargs):
        # No replacement verdict: the owner must reject the real wire grant at its own fence.
        wait_until(worker.stop.is_set, timeout=40, what='authenticated Stop before grant')
        try:
            return activate(*args, worker=worker, **kwargs)
        except AuthorityRefusal as exc:
            (home / 'activation-refusal').write_text(exc.reason)
            raise

    generations.prepare_runtime_generation = churn_while_preparing
    handoff.activate_dispatch_executor = await_operator_stop
