"""Opt-in polling handoff: pending is replayable; claimed means uncertain, never completed.

Synchronous SQLite commits intentionally fence PTB's queue.put/offset boundary. No
worker can finish a write after cancellation has let the poller acknowledge it.
"""

import asyncio
import json
import logging
import os
import stat
import time
from pathlib import Path

from telegram._update import Update
from telegram.error import TelegramError
from telegram.request import RequestData
from telegram.request._requestparameter import RequestParameter

from hermes_cli.sqlite_util import open_db, transaction
from hermes_constants import get_default_hermes_root

MAX_ROWS = 10_000
MAX_PAYLOAD_BYTES = 1_048_576
MAX_TOTAL_BYTES = 64 * 1_048_576
MAX_DB_BYTES = 128 * 1_048_576
# Telegram retains updates for at most 24h; an older key is not safe wire dedup evidence.
WIRE_REDELIVERY_SECONDS = 24 * 60 * 60


class InboxError(TelegramError):
    """Sanitized, non-retryable polling failure (also understood by PTB shutdown)."""


class PollingInbox:
    def __init__(self, home, on_failure):
        self.path = Path(home) / "telegram_polling_inbox" / "inbox.sqlite3"
        self.bot_id = None
        self.parked = False
        self.allowed_offset = 0
        self.failure_event = asyncio.Event()
        self.on_failure = on_failure
        self.hold_paths = (self.path.parent.parent / "ESTOP", get_default_hermes_root() / "ESTOP")

    def held(self):
        for path in self.hold_paths:
            try:
                path.stat()
                return True
            except FileNotFoundError:
                continue
            except OSError:
                return True
        return False

    def park(self, reason):
        if not self.parked:
            self.failure_event.set()
            self.parked = True
            self.on_failure(reason)

    def fail(self, reason):
        self.park(reason)
        raise InboxError(reason) from None

    def require_ready(self):
        if self.parked or self.bot_id is None:
            raise InboxError("Durable Telegram inbox is unbound or parked")

    def _open(self):
        self.require_ready()
        conn = open_db(self.path, db_label="Telegram polling inbox", wal=False, synchronous_full=True)
        try:
            # EXTRA also syncs the rollback-journal unlink; WAL growth is not an eviction policy.
            if conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] != "delete":
                raise InboxError("Durable Telegram inbox requires rollback journaling")
            conn.execute("PRAGMA synchronous=EXTRA")
            pages = MAX_DB_BYTES // conn.execute("PRAGMA page_size").fetchone()[0]
            if conn.execute(f"PRAGMA max_page_count={pages}").fetchone()[0] > pages:
                raise InboxError("Durable Telegram inbox exceeds its storage bound")
            return conn
        except BaseException:
            conn.close()
            raise

    def bind(self, bot_id):
        """Only the initialized getMe identity, never the token prefix, owns this store."""
        try:
            if type(bot_id) is not int or bot_id <= 0 or os.name != "posix":
                raise InboxError("Durable Telegram inbox requires a bot identity and POSIX private storage")
            self.bot_id = bot_id
            directory = self.path.parent
            directory.mkdir(mode=0o700, exist_ok=True)
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:  # windows-footgun: ok; bind refuses non-POSIX before accessing storage
                raise InboxError("Durable Telegram inbox directory is not private")
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            try:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.getuid() or info.st_mode & 0o077):  # windows-footgun: ok; POSIX-only bind
                    raise InboxError("Durable Telegram inbox file is not private")
                os.fsync(fd)
            finally:
                os.close(fd)
            for sibling in directory.iterdir():
                info = sibling.lstat()
                if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                        or info.st_uid != os.getuid() or info.st_mode & 0o077):  # windows-footgun: ok; POSIX-only bind
                    raise InboxError("Durable Telegram inbox contains non-private files")
            with transaction(self._open(), immediate=True) as conn:
                conn.execute("""CREATE TABLE IF NOT EXISTS updates (
                    bot_id INTEGER NOT NULL, update_id INTEGER NOT NULL,
                    raw_json TEXT NOT NULL, received_at REAL NOT NULL,
                    last_received_at REAL NOT NULL, claimed_at REAL,
                    persist_count INTEGER NOT NULL,
                    PRIMARY KEY (bot_id, update_id))""")
            # Persist both the database name and the new private directory before acknowledging.
            for path in (directory, directory.parent):
                fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        except Exception:  # health: allow BLE001 -- any init/storage failure must park polling, never leave a half-initialized inbox answering
            self.fail("Durable Telegram inbox initialization failed; check private storage")

    def persist(self, update_id, raw_json, *, wire=False):
        try:
            self.require_ready()
            if type(update_id) is not int or update_id < 0:
                raise InboxError("Invalid Telegram update ID")
            size = len(raw_json.encode("utf-8"))
            if size > MAX_PAYLOAD_BYTES:
                self.fail("Durable Telegram inbox payload capacity reached")
            with transaction(self._open(), immediate=True) as conn:
                existing = conn.execute(
                    "SELECT raw_json, received_at FROM updates WHERE bot_id=? AND update_id=?",
                    (self.bot_id, update_id)).fetchone()
                if not existing:
                    count, total = conn.execute(
                        "SELECT count(*), coalesce(sum(length(CAST(raw_json AS BLOB))), 0) FROM updates"
                    ).fetchone()
                    if count >= MAX_ROWS or total + size > MAX_TOTAL_BYTES:
                        self.fail("Durable Telegram inbox capacity reached; reconcile before reconnecting")
                    conn.execute("INSERT INTO updates VALUES (?, ?, ?, ?, ?, NULL, 1)",
                                 (self.bot_id, update_id, raw_json, time.time(), time.time()))
                else:
                    if wire:
                        # Only wire JSON is comparable: PTB's queue serialization can add/remove fields.
                        age = time.time() - existing["received_at"]
                        if not 0 <= age < WIRE_REDELIVERY_SECONDS:
                            self.fail("Durable Telegram polling received a stale update ID; reconciliation required")
                        if _canonical_json(raw_json) != _canonical_json(existing["raw_json"]):
                            self.fail("Durable Telegram polling update ID payload collision; reconciliation required")
                    # Even duplicates must cross a durable write, not bypass a failing disk.
                    conn.execute(
                        "UPDATE updates SET last_received_at=?, persist_count=persist_count+1 WHERE bot_id=? AND update_id=?",
                        (time.time(), self.bot_id, update_id))
        except Exception:  # health: allow BLE001 -- persistence fence: any failure parks polling instead of acknowledging an unwritten update
            self.fail("Durable Telegram inbox persistence failed; polling parked")

    def claim(self, update_id):
        try:
            with transaction(self._open(), immediate=True) as conn:
                row = conn.execute("SELECT claimed_at FROM updates WHERE bot_id=? AND update_id=?",
                                   (self.bot_id, update_id)).fetchone()
                if row is None:
                    self.fail("Telegram dispatch refused: update is not durably persisted")
                changed = conn.execute(
                    "UPDATE updates SET claimed_at=? WHERE bot_id=? AND update_id=? AND claimed_at IS NULL",
                    (time.time(), self.bot_id, update_id)).rowcount
            return bool(changed)
        except Exception:  # health: allow BLE001 -- claim fence: any failure parks polling instead of dispatching an unclaimed update
            self.fail("Durable Telegram inbox claim failed; polling parked")

    def replay(self, queue, bot):
        try:
            with transaction(self._open()) as conn:
                rows = conn.execute(
                    "SELECT update_id, raw_json FROM updates WHERE bot_id=? AND claimed_at IS NULL ORDER BY rowid",
                    (self.bot_id,)).fetchall()
            for row in rows:
                update = Update.de_json(json.loads(row[1]), bot)
                if update.update_id != row[0]:
                    self.fail("Durable Telegram inbox replay identity mismatch")
                queue.put_nowait(update)
        except Exception:  # health: allow BLE001 -- replay fence: any failure parks polling instead of silently dropping persisted updates
            self.fail("Durable Telegram inbox replay failed; polling parked")


class DurableUpdateQueue(asyncio.Queue):
    def __init__(self, inbox):
        super().__init__()
        self.inbox = inbox

    def put_nowait(self, item):
        if isinstance(item, Update):
            try:
                self.inbox.persist(item.update_id, item.to_json())
            except InboxError:
                raise
            except Exception:  # health: allow BLE001 -- queue-put fence: a failed durable write must park polling, never enqueue un-persisted
                self.inbox.fail("Durable Telegram queue persistence failed; polling parked")
        # PTB's shutdown sentinel and non-Update tasks keep normal queue accounting.
        return super().put_nowait(item)


async def refuse_remote_webhook(bot, inbox):
    try:
        info = await bot.get_webhook_info()
        if info.url:
            inbox.fail("Durable Telegram polling refuses an existing remote webhook")
    except InboxError:
        raise
    except Exception:  # health: allow BLE001 -- an unverifiable webhook state must park polling, never assume it is absent
        inbox.fail("Durable Telegram polling could not verify remote webhook absence")


def _canonical_json(payload):
    return json.dumps(json.loads(payload), sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _parse_private_response(payload):
    # PTB's default parser logs malformed bodies before raising, including in the progress observer.
    try:
        return json.loads(payload.decode("utf-8", "replace"))
    except ValueError:
        raise TelegramError("Invalid server response") from None


def _redact_inbox_update_logs(record):
    # PTB's fetcher logs Update.__str__ before dispatch, including during cancellation.
    if isinstance(record.args, tuple):
        record.args = tuple(
            f"Update(update_id={arg.update_id}, payload=redacted)"
            if isinstance(arg, Update) and getattr(type(getattr(arg, "_bot", None)), "_durable_polling_inbox", False)
            else arg for arg in record.args)
    return True


def guard_bot(bot, inbox):
    """Per-instance PTB seam: never mutate webhooks, and never log getUpdates payloads."""
    logging.getLogger("telegram.ext.Application").addFilter(_redact_inbox_update_logs)
    for request in bot._request:
        if request.parse_json_payload is _parse_private_response:
            continue

        class PrivatePollingRequest(type(request)):
            __slots__ = ()
            parse_json_payload = staticmethod(_parse_private_response)

        request.__class__ = PrivatePollingRequest

    class GuardedPollingBot(type(bot)):
        __slots__ = ()
        _durable_polling_inbox = True

        async def _do_post(self, endpoint, data, **kwargs):
            # Runs AFTER PTB has merged api_kwargs/defaults, including camelCase aliases.
            if endpoint in ("deleteWebhook", "setWebhook"):
                inbox.require_ready()
                if endpoint == "setWebhook" or data.get("drop_pending_updates") not in (None, False):
                    inbox.fail("Durable Telegram polling forbids webhook mutation or queue discard")
                # PTB unconditionally deletes on bootstrap, even with drop=False. No HTTP delete.
                await refuse_remote_webhook(self, inbox)
                return True
            if endpoint not in ("getUpdates", "getWebhookInfo"):
                return await super()._do_post(endpoint, data, **kwargs)
            inbox.require_ready()
            try:
                offset = data.get("offset", 0)
                if endpoint == "getUpdates" and (type(offset) is not int or not 0 <= offset <= inbox.allowed_offset):
                    inbox.fail("Durable Telegram polling refuses an uncommitted or negative offset")
                # Bot._do_post debug-logs the result. Use the same request without that log.
                request = self._request[0 if endpoint == "getUpdates" else 1]
                result = await request.post(
                    url=f"{self._base_url}/{endpoint}",
                    request_data=RequestData(parameters=[RequestParameter.from_input(k, v) for k, v in data.items()]),
                    **kwargs)
                if endpoint == "getWebhookInfo":
                    return result
                if not isinstance(result, list) or len(result) > 100:
                    inbox.fail("Durable Telegram polling received an invalid batch")
                for raw in result:
                    payload = json.dumps(raw, ensure_ascii=False, separators=(",", ":"))
                    # Validate before Bot.get_updates' payload-bearing parse-error logger can run.
                    parsed = Update.de_json(raw, self)
                    inbox.persist(parsed.update_id, payload, wire=True)
                if result:
                    inbox.allowed_offset = max(inbox.allowed_offset, max(raw["update_id"] for raw in result) + 1)
                return result
            except InboxError:
                raise
            except Exception:  # health: allow BLE001 -- transport fence (incl. 409): park polling rather than PTB's destructive retry
                # Includes 409: no PTB/Hermes destructive retry, no exception/response contents.
                inbox.fail("Durable Telegram polling transport or response failed; polling parked")

    # Same-layout subclassing is also used by the adapter's polling request instrumenter.
    object.__setattr__(bot, "__class__", GuardedPollingBot)
