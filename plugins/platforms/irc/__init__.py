from .tools import register_tools


def register(ctx):
    # Discovery loads this package to register client tools before platform activation.
    from .adapter import register as register_platform

    register_tools(ctx)
    register_platform(ctx)

__all__ = ["register"]
