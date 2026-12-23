"""Durable Telegram polling invariants. Real PTB/SQLite, credential-free request transport."""

import asyncio
import json
import logging
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

pytest.importorskip("telegram")
from telegram import Update
from telegram.ext import Application, TypeHandler
from telegram.request import BaseRequest

from gateway.config import PlatformConfig
from plugins.platforms.telegram import polling_inbox as storage
from plugins.platforms.telegram.adapter import TelegramAdapter
from plugins.platforms.telegram.update_admission import TelegramApplication

pytestmark = pytest.mark.platforms("posix")


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = tmp_path / "profile"
    path.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(path))
    monkeypatch.setenv("TELEGRAM_WEBHOOK_URL", "")
    return path


def test_fleet_hold_applies_to_profile_inbox(tmp_path, monkeypatch):
    profile = tmp_path / "fleet" / "profiles" / "cto"
    profile.mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(profile))
    inbox = storage.PollingInbox(profile, lambda reason: pytest.fail(reason))
    assert not inbox.held()
    (tmp_path / "fleet" / "ESTOP").touch()
    assert inbox.held()


def raw(uid=10):
    return {"update_id": uid, "message": {
        "message_id": uid, "date": 1800000000,
        "chat": {"id": 42, "type": "private"},
        "from": {"id": 88, "is_bot": False, "first_name": "Offline"},
        "text": "PRIVATE-INBOX-PAYLOAD",
    }, "future_api_field": {"preserved": True}}


def inventory(inbox):
    conn = sqlite3.connect(f"file:{inbox.path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute("SELECT * FROM updates ORDER BY bot_id, update_id").fetchall()
    finally:
        conn.close()


def store(home, bot_id=111):
    inbox = storage.PollingInbox(home, Mock())
    inbox.bind(bot_id)
    return inbox


class Wire(BaseRequest):
    def __init__(self, *, webhook="", bot_id=111):
        self.webhook = webhook
        self.bot_id = bot_id
        self.calls = []
        self.batches = asyncio.Queue()
        self.cleanup = []
        self.responses = {}

    @property
    def read_timeout(self):
        return 1

    async def initialize(self):
        pass

    async def shutdown(self):
        pass

    async def do_request(self, url, method, request_data=None, **kwargs):
        endpoint = url.rsplit("/", 1)[-1]
        params = request_data.parameters if request_data else {}
        self.calls.append((endpoint, params))
        if endpoint in self.responses:
            return self.responses[endpoint]
        if endpoint == "getMe":
            result = {"id": self.bot_id, "is_bot": True, "first_name": "Offline", "username": "offline_bot"}
        elif endpoint == "getWebhookInfo":
            result = {"url": self.webhook, "has_custom_certificate": False, "pending_update_count": 0}
        elif endpoint == "getUpdates":
            result = self.cleanup if params.get("timeout") == 0 else await self.batches.get()
            if isinstance(result, tuple):
                status, payload = result
                return status, json.dumps(payload).encode()
        else:
            raise AssertionError("No sends, webhook mutation, or real requests allowed")
        return 200, json.dumps({"ok": True, "result": result}).encode()


def adapter_fixture(monkeypatch, *, wire=None, extra=None, callback=None):
    wire = wire or Wire()
    adapter = TelegramAdapter(PlatformConfig(
        enabled=True, token="999:offline-test", extra={"durable_polling_inbox": True, **(extra or {})}))
    # Token prefix intentionally differs from getMe identity. No filesystem locks or runtime publication.
    monkeypatch.setattr(adapter, "_acquire_platform_lock", lambda *args: True)
    monkeypatch.setattr(adapter, "_release_platform_lock", lambda: None)
    monkeypatch.setattr(adapter, "_write_runtime_status_safe", Mock())
    general = Wire(webhook=wire.webhook, bot_id=wire.bot_id)
    general.calls = wire.calls
    general.responses = wire.responses
    monkeypatch.setattr(adapter, "_build_ptb_requests", AsyncMock(
        return_value=(general, adapter._instrument_polling_request(wire))))
    monkeypatch.setattr(adapter, "_start_post_connect_housekeeping", lambda: None)
    monkeypatch.setattr(adapter, "_restart_task_attr", lambda name, coroutine: coroutine.close())
    monkeypatch.setattr(adapter, "_register_handlers", lambda app: None)
    callbacks, checks = [], []

    async def native(update, context):
        # This read uses another SQLite connection: the claim must already be committed.
        row = next(row for row in inventory(adapter._durable_inbox) if row["update_id"] == update.update_id)
        assert row["claimed_at"] is not None
        callbacks.append(update.update_id)
        if callback:
            await callback(update, context)

    class NativeHandler(TypeHandler):
        def check_update(self, update):
            if isinstance(update, Update):
                row = next(row for row in inventory(adapter._durable_inbox) if row["update_id"] == update.update_id)
                assert row["claimed_at"] is not None
                checks.append(update.update_id)
            return super().check_update(update)

    monkeypatch.setattr(adapter, "_wire_plugin_handlers", lambda app: app.add_handler(NativeHandler(Update, native), group=-10))
    return adapter, wire, callbacks, checks


@pytest.mark.parametrize("value", [None, "false", "true", 0, 1, {}, []])
def test_malformed_opt_in_refuses_instead_of_disabling(home, value):
    with pytest.raises(ValueError, match="must be a boolean"):
        TelegramAdapter(PlatformConfig(extra={"durable_polling_inbox": value}))


def test_only_legacy_polling_honors_cold_boot_discard(home):
    extra = {"drop_pending_on_cold_boot": True}
    legacy = TelegramAdapter(PlatformConfig(extra=extra))
    assert legacy._durable_inbox is None
    assert legacy._cold_boot_drop_pending(is_reconnect=False)
    protected = TelegramAdapter(PlatformConfig(extra={**extra, "durable_polling_inbox": True}))
    assert not protected._cold_boot_drop_pending(is_reconnect=False)


@pytest.mark.asyncio
async def test_queue_commit_before_return_duplicate_disk_failure_and_control_tasks(home, monkeypatch):
    inbox = store(home)
    queue = storage.DurableUpdateQueue(inbox)
    item = Update.de_json(raw(), None)
    await queue.put(item)
    assert len(inventory(inbox)) == 1
    assert inventory(inbox)[0]["claimed_at"] is None
    assert json.loads(inventory(inbox)[0]["raw_json"])["future_api_field"] == {"preserved": True}
    assert inbox.path.stat().st_mode & 0o777 == 0o600
    assert inbox.path.parent.stat().st_mode & 0o777 == 0o700
    assert all(path.stat().st_mode & 0o077 == 0 for path in inbox.path.parent.iterdir())

    original_transaction = storage.transaction

    @contextmanager
    def failing_commit(conn, **kwargs):
        with original_transaction(conn, **kwargs) as tx:
            yield tx
            raise sqlite3.OperationalError("disk failure with PRIVATE-INBOX-PAYLOAD")

    monkeypatch.setattr(storage, "transaction", failing_commit)
    with pytest.raises(storage.InboxError, match="persistence failed") as error:
        await queue.put(item)  # Duplicate must attempt a durable write too.
    assert "PRIVATE-INBOX-PAYLOAD" not in str(error.value)
    assert inbox.parked and queue.qsize() == 1
    assert len(inventory(inbox)) == 1
    control = object()
    await queue.put(control)
    assert await queue.get() is item
    queue.task_done()
    assert await queue.get() is control
    queue.task_done()
    await asyncio.wait_for(queue.join(), 5)


@pytest.mark.parametrize("bound", ["MAX_ROWS", "MAX_TOTAL_BYTES", "MAX_PAYLOAD_BYTES"])
def test_capacity_is_visible_backpressure_not_eviction(home, monkeypatch, bound):
    inbox = store(home)
    payload = json.dumps(raw())
    inbox.persist(10, payload)
    assert inbox.claim(10)
    monkeypatch.setattr(storage, bound, 1 if bound == "MAX_ROWS" else len(payload.encode()))
    # A claimed row still consumes capacity; nothing auto-retires it.
    with pytest.raises(storage.InboxError):
        inbox.persist(11, json.dumps(raw(11)) + " ")
    assert inbox.parked
    assert "capacity" in inbox.on_failure.call_args.args[0]
    assert [(r["update_id"], r["claimed_at"] is not None) for r in inventory(inbox)] == [(10, True)]


@pytest.mark.asyncio
@pytest.mark.parametrize("callback_fails", [False, True])
async def test_crash_before_claim_replays_after_claim_never_replays_or_retires(home, monkeypatch, caplog, callback_fails):
    caplog.set_level(logging.INFO, logger="plugins.platforms.telegram.update_admission")
    seed = store(home)
    seed.persist(10, json.dumps(raw()))
    # Legacy completion is NOT evidence for a newly bounded inbox record.
    receipt = home / "telegram_update_receipts_111.json"
    receipt.write_text(json.dumps({"update_ids": {"10": time.time()}}), encoding="utf-8")
    original_receipt = receipt.read_bytes()

    async def callback(update, context):
        if callback_fails:
            raise RuntimeError("synthetic callback failure")

    for expected in ([10], []):
        adapter, wire, callbacks, checks = adapter_fixture(monkeypatch, callback=callback)
        wire.batches.put_nowait([])
        try:
            assert await asyncio.wait_for(adapter.connect(), 5)
            await asyncio.wait_for(adapter._app.update_queue.join(), 5)
            assert callbacks == checks == expected
            assert adapter._durable_inbox.bot_id == 111  # actual getMe, not token prefix 999
            await adapter._app.update_queue.put(Update.de_json(raw(), adapter._bot))
            await asyncio.wait_for(adapter._app.update_queue.join(), 5)
            assert callbacks == checks == expected  # Native check_update is not called for a duplicate.
            assert len(inventory(seed)) == 1 and inventory(seed)[0]["claimed_at"] is not None
            assert receipt.read_bytes() == original_receipt
        finally:
            await asyncio.wait_for(adapter.disconnect(), 5)
        assert not {"deleteWebhook", "setWebhook"} & {endpoint for endpoint, _ in wire.calls}
    assert "matched no core handler" not in caplog.text


@pytest.mark.asyncio
async def test_estop_leaves_duplicates_pending_until_next_explicit_connection(home, monkeypatch):
    hold = home / "ESTOP"
    hold.touch()
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    adopt = adapter._admit_topic_follow
    routed = []

    def route(message):
        routed.append(inventory(adapter._durable_inbox)[0]["claimed_at"])
        return adopt(message)

    monkeypatch.setattr(adapter, "_admit_topic_follow", route)
    wire.batches.put_nowait([raw(), raw()])
    try:
        assert await asyncio.wait_for(adapter.connect(), 5)
        app = adapter._app
        await asyncio.wait_for(app.update_queue.join(), 5)
        inbox = adapter._durable_inbox
        assert len(inventory(inbox)) == 1 and inventory(inbox)[0]["claimed_at"] is None
        assert not callbacks and not checks and not routed
        hold.unlink()
        await asyncio.wait_for(app.update_queue.join(), 5)
        assert inventory(inbox)[0]["claimed_at"] is None  # release alone does not secretly replay
        await asyncio.wait_for(adapter.disconnect(), 5)
        assert app.update_queue._unfinished_tasks == 0
        wire.batches.put_nowait([raw()])  # duplicate of the pending replay
        assert await asyncio.wait_for(adapter.connect(is_reconnect=True), 5)
        await asyncio.wait_for(adapter._app.update_queue.join(), 5)
        assert callbacks == checks == [10]
        assert len(routed) == 1 and routed[0] is not None
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)


@pytest.mark.asyncio
async def test_real_updater_queue_commit_failure_never_advances_or_acknowledges_on_stop(home, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    wire.batches.put_nowait([raw(10), raw(11)])
    original_put = storage.DurableUpdateQueue.put_nowait
    original_transaction = storage.transaction
    fail_commit = False

    @contextmanager
    def transaction(conn, **kwargs):
        nonlocal fail_commit
        fail = fail_commit
        fail_commit = False
        with original_transaction(conn, **kwargs) as tx:
            yield tx
            if fail:
                raise sqlite3.OperationalError("PRIVATE-INBOX-PAYLOAD")

    def put(queue, item):
        nonlocal fail_commit
        if isinstance(item, Update) and item.update_id == 11:
            fail_commit = True
        return original_put(queue, item)

    monkeypatch.setattr(storage, "transaction", transaction)
    monkeypatch.setattr(storage.DurableUpdateQueue, "put_nowait", put)
    try:
        assert not await asyncio.wait_for(adapter.connect(), 5)
        assert adapter.has_fatal_error and not adapter._fatal_error_retryable
        assert adapter._durable_inbox.parked
        app = adapter._app
        assert app.updater._last_update_id == 0
        assert [row["update_id"] for row in inventory(adapter._durable_inbox)] == [10, 11]
        assert all(row["claimed_at"] is None for row in inventory(adapter._durable_inbox))
        assert not callbacks and not checks
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)
    polls = [params for endpoint, params in wire.calls if endpoint == "getUpdates"]
    assert len(polls) == 1 and polls[0]["offset"] == 0  # cleanup made no remote request
    assert app.update_queue._unfinished_tasks == 0
    assert "PRIVATE-INBOX-PAYLOAD" not in caplog.text
    assert not {"deleteWebhook", "setWebhook"} & {endpoint for endpoint, _ in wire.calls}


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", [True, False])
async def test_webhook_refused_before_polling_or_replay_without_mutation(home, monkeypatch, configured):
    seed = store(home)
    seed.persist(10, json.dumps(raw()))
    wire = Wire(webhook="" if configured else "https://private.invalid/webhook-secret")
    if configured:
        monkeypatch.setenv("TELEGRAM_WEBHOOK_URL", "https://private.invalid/webhook-secret")
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch, wire=wire)
    try:
        assert not await asyncio.wait_for(adapter.connect(), 5)
        assert not callbacks and not checks
        assert inventory(seed)[0]["claimed_at"] is None
        assert not adapter._fatal_error_retryable
        endpoints = [endpoint for endpoint, _ in wire.calls]
        assert not {"getUpdates", "deleteWebhook", "setWebhook"} & set(endpoints)
        if configured:
            assert not endpoints
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)


@pytest.mark.asyncio
async def test_real_ptb_409_parks_without_retry_or_cleanup_rpc(home, monkeypatch, caplog):
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    wire.batches.put_nowait((409, {"ok": False, "description": "PRIVATE-INBOX-PAYLOAD"}))
    try:
        assert not await asyncio.wait_for(adapter.connect(is_reconnect=True), 5)
        assert adapter.has_fatal_error and not adapter._fatal_error_retryable
        assert not callbacks and not checks
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)
    assert [endpoint for endpoint, _ in wire.calls].count("getUpdates") == 1
    assert not {"deleteWebhook", "setWebhook"} & {endpoint for endpoint, _ in wire.calls}
    assert "PRIVATE-INBOX-PAYLOAD" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("method,kwargs", [
    ("get_updates", {"offset": -1}), ("get_updates", {"offset": 200}),
    ("get_updates", {"offset": "malformed"}),
    ("get_updates", {"offset": 0, "api_kwargs": {"offset": 200}}),
    ("delete_webhook", {"drop_pending_updates": True}),
    ("deleteWebhook", {"api_kwargs": {"drop_pending_updates": True}}),
    ("set_webhook", {"url": "https://private.invalid/secret"}),
])
async def test_bot_final_seam_rejects_unsafe_calls_without_a_request(home, monkeypatch, method, kwargs):
    adapter, wire, _, _ = adapter_fixture(monkeypatch)
    inbox = adapter._durable_inbox = storage.PollingInbox(home, adapter._park_durable_polling)
    app = adapter._app = (Application.builder().token("999:offline-test").request(wire).get_updates_request(wire)
                          .application_class(TelegramApplication, {"adapter": adapter})
                          .update_queue(storage.DurableUpdateQueue(inbox)).build())
    try:
        await app.initialize()
        # Binding is mandatory even for offset=0; initialization alone does not authorize transport.
        with pytest.raises(storage.InboxError):
            await app.bot.get_updates(offset=0)
        inbox.bind(app.bot.id)
        before = list(wire.calls)
        with pytest.raises(storage.InboxError):
            await getattr(app.bot, method)(**kwargs)
        assert wire.calls == before
        assert inbox.parked
    finally:
        await app.shutdown()


def test_profile_bot_isolation_claim_atomicity_and_private_path_refusal(home, tmp_path):
    first = store(home, 111)
    first.persist(10, json.dumps(raw()))
    second = store(home, 222)
    second.persist(10, json.dumps(raw()))
    other_home = tmp_path / "other-profile"
    other_home.mkdir()
    other = store(other_home, 111)
    other.persist(10, json.dumps(raw()))
    assert first.claim(10)
    assert not store(home, 111).claim(10)
    assert inventory(second)[1]["claimed_at"] is None
    assert inventory(other)[0]["claimed_at"] is None
    assert len(inventory(first)) == 2
    unsafe_home = tmp_path / "unsafe-profile"
    unsafe_home.mkdir()
    (unsafe_home / "telegram_polling_inbox").symlink_to(first.path.parent, target_is_directory=True)
    refused = storage.PollingInbox(unsafe_home, Mock())
    with pytest.raises(storage.InboxError):
        refused.bind(111)
    assert refused.parked


@pytest.mark.asyncio
async def test_claim_failure_keeps_pending_and_non_update_tasks_keep_ptb_lifecycle(home, monkeypatch):
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    wire.batches.put_nowait([])
    error_callback = AsyncMock()
    control_callback = AsyncMock()
    try:
        assert await asyncio.wait_for(adapter.connect(), 5)
        app = adapter._app
        app.add_error_handler(error_callback)
        app.add_handler(TypeHandler(str, control_callback), group=-20)
        await app.update_queue.put("control")
        await asyncio.wait_for(app.update_queue.join(), 5)
        control_callback.assert_awaited_once()
        inbox = adapter._durable_inbox
        conn = sqlite3.connect(inbox.path)
        try:
            conn.execute("""CREATE TRIGGER reject_claim BEFORE UPDATE OF claimed_at ON updates
                            BEGIN SELECT RAISE(ABORT, 'synthetic claim write failure'); END""")
            conn.commit()
        finally:
            conn.close()
        await app.update_queue.put(Update.de_json(raw(), app.bot))
        await asyncio.wait_for(app.update_queue.join(), 5)
        assert inbox.parked and inventory(inbox)[0]["claimed_at"] is None
        assert not callbacks and not checks
        error_callback.assert_not_awaited()
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)
    assert app.update_queue._unfinished_tasks == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [False, True])
async def test_idle_restart_drains_durable_updates_or_parks_on_unconfirmed_stop(home, monkeypatch, timeout):
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    wire.batches.put_nowait([])
    try:
        assert await asyncio.wait_for(adapter.connect(), 5)
        app = adapter._app
        stop = type(app.updater).stop

        async def stop_with_pending_update(updater):
            if timeout:
                raise TimeoutError("unconfirmed polling stop")
            await app.update_queue.put(Update.de_json(raw(56), adapter._bot))
            await stop(updater)

        with monkeypatch.context() as patch:
            patch.setattr(type(app.updater), "stop", stop_with_pending_update)
            if timeout:
                with pytest.raises(TimeoutError):
                    await adapter.settle_inbound_for_restart()
                assert adapter._durable_inbox.parked
                assert adapter.has_fatal_error and not adapter._fatal_error_retryable
                return
            assert await asyncio.wait_for(adapter.settle_inbound_for_restart(), 5)
        assert callbacks == checks == [56]
        assert not app.updater.running
        wire.batches.put_nowait([])
        await adapter.resume_inbound_after_restart()
        assert app.updater.running
        await app.update_queue.put(Update.de_json(raw(56), adapter._bot))
        await asyncio.wait_for(app.update_queue.join(), 5)
        assert callbacks == checks == [56]
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)


@pytest.mark.asyncio
async def test_stop_cleanup_response_is_persisted_for_next_explicit_connect(home, monkeypatch):
    adapter, wire, callbacks, _ = adapter_fixture(monkeypatch)
    wire.batches.put_nowait([])
    try:
        assert await asyncio.wait_for(adapter.connect(), 5)
        inbox = adapter._durable_inbox
        wire.cleanup = [raw(55)]
        await asyncio.wait_for(adapter.disconnect(), 5)
        assert not callbacks
        row = inventory(inbox)[0]
        assert row["update_id"] == 55 and row["claimed_at"] is None
        assert json.loads(row["raw_json"]) == raw(55)
        wire.cleanup = []
        wire.batches.put_nowait([])
        assert await asyncio.wait_for(adapter.connect(is_reconnect=True), 5)
        await asyncio.wait_for(adapter._app.update_queue.join(), 5)
        assert callbacks == [55]
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["getUpdates", "getWebhookInfo"])
@pytest.mark.parametrize("status", [200, 502])
async def test_malformed_protected_responses_never_log_body_or_report_progress(
        home, monkeypatch, caplog, endpoint, status):
    caplog.set_level(logging.DEBUG)
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    marker = "PRIVATE-MALFORMED-RESPONSE"
    wire.responses[endpoint] = (status, ("{broken " + marker).encode())
    try:
        assert not await asyncio.wait_for(adapter.connect(), 5)
        assert adapter._durable_inbox.parked and not adapter._fatal_error_retryable
        assert not adapter._polling_progress_event.is_set()
        assert adapter._updates_received_total == 0
        assert not callbacks and not checks
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)
    assert marker not in caplog.text
    polls = [params for method, params in wire.calls if method == "getUpdates"]
    assert len(polls) == (1 if endpoint == "getUpdates" else 0)
    assert all(params["offset"] == 0 for params in polls)
    # Protection is per request instance; the baseline parser/logging contract is untouched.
    caplog.clear()
    with pytest.raises(storage.TelegramError):
        BaseRequest.parse_json_payload(("{broken " + marker).encode())
    assert marker in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("collision", ["stale", "changed_payload"])
async def test_wire_collision_parks_before_ack_and_leaves_uncertain_record_intact(
        home, monkeypatch, caplog, collision):
    caplog.set_level(logging.DEBUG)
    seed = store(home)
    seed.persist(10, json.dumps(raw()), wire=True)
    assert seed.claim(10)
    incoming = raw()
    if collision == "stale":
        conn = sqlite3.connect(seed.path)
        try:
            conn.execute("UPDATE updates SET received_at=?", (time.time() - 8 * 24 * 60 * 60,))
            conn.commit()
        finally:
            conn.close()
        # A recent queue persistence cannot rejuvenate an old wire identity.
        await storage.DurableUpdateQueue(seed).put(Update.de_json(raw(), None))
    else:
        incoming["message"]["text"] = "PRIVATE-CHANGED-PAYLOAD"
    before = [dict(row) for row in inventory(seed)]
    adapter, wire, callbacks, checks = adapter_fixture(monkeypatch)
    wire.batches.put_nowait([incoming])
    try:
        assert not await asyncio.wait_for(adapter.connect(), 5)
        assert adapter._durable_inbox.parked and not adapter._fatal_error_retryable
        assert adapter._durable_inbox.allowed_offset == 0
        assert adapter._app.updater._last_update_id == 0
        assert not callbacks and not checks
    finally:
        await asyncio.wait_for(adapter.disconnect(), 5)
    assert [dict(row) for row in inventory(seed)] == before
    polls = [params for endpoint, params in wire.calls if endpoint == "getUpdates"]
    assert len(polls) == 1 and polls[0]["offset"] == 0
    assert "PRIVATE-INBOX-PAYLOAD" not in caplog.text
    assert "PRIVATE-CHANGED-PAYLOAD" not in caplog.text


@pytest.mark.asyncio
async def test_only_wire_json_is_compared_not_ptb_queue_serialization(home):
    inbox = store(home)
    payload = raw()
    payload["message"]["edit_date"] = None  # PTB omits None when serializing the queue object.
    original = json.dumps(payload, indent=2)
    inbox.persist(10, original, wire=True)
    first = dict(inventory(inbox)[0])
    item = Update.de_json(payload, None)
    assert json.loads(item.to_json()) != payload
    queue = storage.DurableUpdateQueue(inbox)
    await queue.put(item)
    reordered = dict(reversed(list(payload.items())))
    inbox.persist(10, json.dumps(reordered, separators=(",", ":")), wire=True)
    row = inventory(inbox)[0]
    assert not inbox.parked
    assert row["raw_json"] == original
    assert row["received_at"] == first["received_at"]
    assert row["persist_count"] == first["persist_count"] + 2
    assert await queue.get() is item
    queue.task_done()
    await asyncio.wait_for(queue.join(), 5)
