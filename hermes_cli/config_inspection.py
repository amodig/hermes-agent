"""Config-read policy established before importing config or provider metadata."""
from contextlib import contextmanager
from contextvars import ContextVar

_INSPECTING_CONFIG = ContextVar("inspecting_config", default=False)


@contextmanager
def inspection_config_scope():
    """Keep passive reads from initializing homes, backups or provider catalogs."""
    from hermes_cli.config_store import without_config_backups

    token = _INSPECTING_CONFIG.set(True)
    try:
        with without_config_backups():
            yield
    finally:
        _INSPECTING_CONFIG.reset(token)
