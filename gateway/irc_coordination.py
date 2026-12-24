"""Process-owned IRC coordination state and private gateway control verbs."""
from __future__ import annotations

import asyncio
import concurrent.futures
import time
import uuid
from collections import deque

from gateway.irc_wire import MAX_BODY_BYTES, is_request_id, normalize_body, parse_address

COORDINATION_ENDPOINT = ("z300.barracuda-trout.ts.net", 6697)
# The same agents network, for a host that runs no Tailscale: the sanctioned SSH
# tunnel (arttula-tunnel.service) forwards this loopback port to the agents Ergo's
# plaintext listener, so the tunnel — not TLS — is what protects the transport.
TUNNEL_COORDINATION_ENDPOINT = ("127.0.0.1", 16697)
COORDINATION_ENDPOINTS = frozenset({COORDINATION_ENDPOINT, TUNNEL_COORDINATION_ENDPOINT})
REQUIRED_CAPS = frozenset({"sasl", "message-tags", "account-tag", "server-time", "batch"})
HUMAN_ACCOUNT = "amodig"
AGENT_ACCOUNTS = frozenset({"agent-hermes-cto", "agent-jeeves"} | {
    f"agent-omp-{host}-{slot:02d}" for host in ("loota", "z300", "cirrus7") for slot in range(1, 5)})
ALLOWED_ACCOUNTS = AGENT_ACCOUNTS | {HUMAN_ACCOUNT}
REQUEST_TIMEOUT = 60.0
REPLY_TIMEOUT = 55.0
CONTROL_TIMEOUT = 65.0
DEDUPE_SECONDS = 600
DEDUPE_IDS = 1024
REQUESTS_PER_MINUTE = 6
INBOX_LIMIT = 100
INBOX_READ_LIMIT = 20
HELLO_REPLY_INTERVAL = 5.0


class CoordinationState:
    """Process-owned account admission; plugin module replacement must not reset it."""

    def __init__(self):
        from gateway.platforms.helpers import MessageDeduplicator

        self.replay = MessageDeduplicator(max_size=DEDUPE_IDS, ttl_seconds=DEDUPE_SECONDS)
        self.accepted_at: dict[str, deque[float]] = {}
        self.note_accepted_at: dict[str, list[float]] = {}
        self.dispatch: asyncio.Task | None = None


_coordination_states: dict[str, CoordinationState] = {}


def coordination_state(account) -> CoordinationState:
    # Only the fixed coordination roster persists; ordinary/invalid config stays instance-local.
    if not isinstance(account, str) or account not in AGENT_ACCOUNTS:
        return CoordinationState()
    state = _coordination_states.get(account)
    if state is None:
        state = _coordination_states.setdefault(account, CoordinationState())
    return state


def is_coordination_source(source) -> bool:
    """Recognize durable consultation origins even when their adapter is offline."""
    return (getattr(getattr(source, "platform", None), "value", None) == "irc"
            and is_request_id(getattr(source, "thread_id", None)))


def irc_platform_config():
    """Read IRC settings with the same precedence as gateway activation."""
    from gateway.config import PlatformConfig
    from gateway.config_loader import platform_blocks
    from hermes_constants import get_hermes_home

    blocks = platform_blocks(get_hermes_home(), also=frozenset({"irc"}))
    return PlatformConfig.from_dict(blocks.get("irc", {}))


def record_irc_startup_route(route):
    """Record the adapter's sanitized transport inputs for lifecycle verification."""
    from hermes_cli.gateway_startup_inputs import record_gateway_startup_route

    record_gateway_startup_route("irc", route)


def query_irc_advisory(verb, params):
    """Route only supported advisory operations to this runtime profile's owner."""
    if verb not in ("irc-status", "irc-read", "irc-send"):
        return None
    from gateway.control_socket import query_gateway_control
    from hermes_cli.gateway import host_multiplexer_serving
    from hermes_cli.profiles import current_profile_name
    from hermes_constants import get_hermes_home

    profile = current_profile_name()
    if not profile:
        return None
    owner = host_multiplexer_serving(profile)
    if owner is not None and not owner.serves(profile):
        return None
    home = owner.home if owner is not None else get_hermes_home()
    return query_gateway_control(home, verb, params={**params, "profile": profile}, timeout=15)


def _wait(loop, coroutine, cancelled):
    """Run one adapter call on the gateway loop; ``(result, failure)`` without blocking it."""
    future = None
    deadline = time.monotonic() + CONTROL_TIMEOUT
    try:
        future = asyncio.run_coroutine_threadsafe(coroutine, loop)
        while True:
            if cancelled is not None and cancelled.is_set():
                return None, "cancelled"
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None, "timeout"
            try:
                return future.result(timeout=min(remaining, 0.1)), None
            except concurrent.futures.TimeoutError:
                continue
    except Exception:  # health: allow BLE001 -- a failed peer future must not disclose internal exceptions over IRC
        return None, "unavailable"
    finally:
        if future is None:
            coroutine.close()
        elif not future.done():
            future.cancel()


async def _profile_action(runner, profile, action):
    """Resolve one served profile's live coordination adapter without opening a client."""
    from gateway.config import Platform
    from gateway.run import _async_profile_runtime_scope

    if not isinstance(profile, str) or not profile or profile not in runner.served_profile_names():
        return None
    home = (runner._served_profile_homes or {}).get(profile)
    if home is None and profile != (runner._primary_profile_name or "default"):
        return None
    async with runner._async_scope_or_null(_async_profile_runtime_scope, home):
        # Shared-bot message routing does not confer ownership of an IRC endpoint or inbox.
        adapters = (runner.adapters if profile == (runner._primary_profile_name or "default")
                    else runner._profile_adapters.get(profile, {}))
        adapter = adapters.get(Platform("irc"))
        if adapter is None or not adapter.coordination or not adapter.is_connected:
            return None
        return await action(adapter)


def irc_request_verb(runner, loop):
    """Bridge the blocking private control socket to the profile's live adapter, never a new client."""
    def handler(params, *, cancelled=None):
        request_id = str(uuid.uuid4())
        error = lambda reason: {"requestId": request_id, "error": reason}
        if cancelled is not None and cancelled.is_set():
            return error("cancelled")
        profile, target, question = (params.get(key) for key in ("profile", "target", "question"))
        parsed = parse_address(target) if isinstance(target, str) else None
        if (not isinstance(profile, str) or not profile or parsed is None or parsed[0] not in AGENT_ACCOUNTS
                or not isinstance(question, str) or not question.strip()):
            return error("invalid-request")
        if len(normalize_body(question).encode("utf-8")) > MAX_BODY_BYTES:
            return error("request-too-long")

        async def action(adapter):
            return await adapter.request_peer(target, question, request_id=request_id)

        result, failure = _wait(loop, _profile_action(runner, profile, action), cancelled)
        if failure is not None:
            return error(failure)
        return result if isinstance(result, dict) else error("unavailable")
    return handler


def irc_status_verb(runner, loop):
    """Return this profile's live coordination status and current peer addresses."""
    def handler(params, *, cancelled=None):
        profile = params.get("profile")

        async def action(adapter):
            return adapter.status_payload()

        result, failure = _wait(loop, _profile_action(runner, profile, action), cancelled)
        return {"error": failure} if failure is not None else (result or {"error": "unavailable"})
    return handler


def irc_read_verb(runner, loop):
    """Read the profile-owned inbox non-destructively; never opens a second IRC client."""
    def handler(params, *, cancelled=None):
        profile, limit = params.get("profile"), params.get("limit", 10)
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= INBOX_READ_LIMIT:
            return {"error": "invalid-limit"}

        async def action(adapter):
            return adapter.read_inbox(limit)

        result, failure = _wait(loop, _profile_action(runner, profile, action), cancelled)
        return {"error": failure} if failure is not None else (result or {"error": "unavailable"})
    return handler


def irc_send_verb(runner, loop):
    """Queue one advisory note on the live connection; it never becomes a model turn."""
    def handler(params, *, cancelled=None):
        note_id = str(uuid.uuid4())
        error = lambda reason: {"noteId": note_id, "error": reason}
        if cancelled is not None and cancelled.is_set():
            return error("cancelled")
        profile, target, text = (params.get(key) for key in ("profile", "target", "text"))
        if not isinstance(profile, str) or not profile:
            return error("unavailable")
        if target != "*":
            parsed = parse_address(target) if isinstance(target, str) else None
            if parsed is None or parsed[0] == HUMAN_ACCOUNT or parsed[0] not in AGENT_ACCOUNTS:
                return error("invalid-target")
        if not isinstance(text, str) or not normalize_body(text):
            return error("empty-text")
        if len(normalize_body(text).encode("utf-8")) > MAX_BODY_BYTES:
            return error("note-too-long")

        async def action(adapter):
            return await adapter.send_note(target, text, note_id=note_id)

        result, failure = _wait(loop, _profile_action(runner, profile, action), cancelled)
        if failure is not None:
            return error(failure)
        return result if isinstance(result, dict) else error("unavailable")
    return handler
