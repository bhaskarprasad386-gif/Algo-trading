"""Durable, multi-worker browser-facing scanner page WebSocket.

Only public scanner read models belong on this channel. One DB journal tailer
per worker fans out to local sockets; browser commands are limited to
subscription and resynchronization in this transport.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import queue as thread_queue
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from time import monotonic, sleep
from typing import Any, Callable
from urllib.parse import urlparse

from pathlib import Path

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import Column, Float, Index, Integer, JSON, MetaData, String, Table, Text, create_engine, delete, event, func, insert, literal, select, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.pool import StaticPool

from app.core.database import engine as _app_engine
from app.core.bounded_read_executor import BoundedReadExecutor, ReadExecutorBusy, ReadExecutorTimeout


def _resolve_page_push_database_url() -> str:
    configured = str(os.getenv("SCANNER_PAGE_WS_DATABASE_URL", "") or "").strip()
    if configured:
        return configured
    if _app_engine.url.get_backend_name() == "sqlite":
        database = str(_app_engine.url.database or "").strip()
        if not database or database == ":memory:":
            return "sqlite:///:memory:"
        target = Path(database).resolve().with_name("scanner_page_push.sqlite3")
        target.parent.mkdir(parents=True, exist_ok=True)
        return f"sqlite:///{target}"
    return "sqlite:///:memory:"


def _create_page_push_engine():
    url = _resolve_page_push_database_url()
    is_memory = url == "sqlite:///:memory:" or ":memory:" in url
    kwargs: dict[str, Any] = {"connect_args": {"check_same_thread": False}}
    if is_memory:
        kwargs["poolclass"] = StaticPool
    else:
        kwargs["pool_pre_ping"] = True
        kwargs["pool_size"] = 4
        kwargs["max_overflow"] = 4
    page_engine = create_engine(url, **kwargs)

    @event.listens_for(page_engine, "connect")
    def _configure_page_push_sqlite(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA synchronous=NORMAL")
            cursor.execute("PRAGMA busy_timeout=5000")
            cursor.execute("PRAGMA wal_autocheckpoint=1000")
            cursor.execute("PRAGMA journal_size_limit=67108864")
        finally:
            cursor.close()

    return page_engine


engine = _create_page_push_engine()

router = APIRouter(tags=["page-push"])
PAGE_CHANNELS = frozenset({
    "iv-skew-flip",
    "weekly-swing",
    "early-impulse",
})
QUEUE_SIZE = 32
HEARTBEAT_SECONDS = 20.0
DISPATCH_POLL_SECONDS = 0.25
JOURNAL_RETENTION_EVENTS = 10_000
JOURNAL_PRUNE_INTERVAL = 100
_log = logging.getLogger(__name__)
# Separate browser read planes; a hung snapshot never consumes tailer capacity.
_page_tail_executor = BoundedReadExecutor("page-tail", 1)
_page_cursor_executor = BoundedReadExecutor("page-cursor", 2)
_page_snapshot_executor = BoundedReadExecutor("page-snapshot", 2)
_page_frame_executor = BoundedReadExecutor("page-frame", 8)
MAX_COMMAND_BYTES = 16 * 1024
MAX_FRAME_BYTES = 2 * 1024 * 1024
SEND_TIMEOUT_SECONDS = 1.0


class _CommandBudget:
    """Per-connection bounded token bucket, no registry of remote addresses."""
    def __init__(self):
        self.tokens = 8.
        self.last = monotonic()

    def accept(self, raw: str) -> bool:
        if not isinstance(raw, str) or len(raw) > MAX_COMMAND_BYTES:
            return False
        try:
            if len(raw.encode()) > MAX_COMMAND_BYTES:
                return False
        except UnicodeError:
            return False
        now = monotonic()
        self.tokens = min(8., self.tokens + (now - self.last) * 2.)
        self.last = now
        if self.tokens < 1.:
            return False
        self.tokens -= 1.
        return True


class _BrowserOverload(RuntimeError):
    pass


def _encode_page_frame(frame):
    value = json.dumps(frame, ensure_ascii=False, separators=(",", ":"))
    if len(value.encode("utf-8")) > MAX_FRAME_BYTES:
        raise _BrowserOverload("browser frame too large")
    return value


async def _send_page_json(websocket, frame):
    encoded = await _page_frame_executor.run(_encode_page_frame, frame, timeout=2.0)
    await asyncio.wait_for(websocket.send_text(encoded), timeout=SEND_TIMEOUT_SECONDS)


async def _bounded_snapshot(page):
    return await _page_snapshot_executor.run(_consistent_snapshot_frame, page, timeout=3.0)


def page_read_executor_snapshot():
    return {name: executor.snapshot() for name, executor in (
        ("tail", _page_tail_executor), ("cursor", _page_cursor_executor),
        ("snapshot", _page_snapshot_executor), ("frame", _page_frame_executor),
    )}


metadata = MetaData()
events = Table(
    "algo_scanner_page_ws_events", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("page", String(64), nullable=False, index=True),
    Column("page_sequence", Integer, nullable=False),
    Column("event", String(24), nullable=False),
    Column("data", JSON, nullable=False),
    Column("created_at", Float, nullable=False, index=True),
)
sequences = Table(
    "algo_scanner_page_ws_sequences", metadata,
    Column("page", String(64), primary_key=True),
    Column("sequence", Integer, nullable=False, default=0),
)
Index("ix_algo_scanner_page_ws_page_sequence", events.c.page, events.c.page_sequence)
metadata.create_all(bind=engine)

_snapshot_providers: dict[str, Callable[[], dict[str, Any]]] = {}
_payload_enrichers: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {}
_subscribers: set[tuple[asyncio.Queue, frozenset[str]]] = set()
_dispatch_task: asyncio.Task | None = None
_dispatch_loop: asyncio.AbstractEventLoop | None = None
_dispatch_ready: asyncio.Event | None = None
_subscriber_lock = threading.RLock()


def _seed_sequences() -> None:
    for page in PAGE_CHANNELS:
        try:
            with engine.begin() as connection:
                current = connection.execute(
                    select(sequences.c.page).where(sequences.c.page == page)
                ).first()
                if current is None:
                    connection.execute(insert(sequences).values(page=page, sequence=0))
        except IntegrityError:
            # Another worker may have seeded the same page concurrently.
            pass


_seed_sequences()


def configure_snapshot_provider(page: str, provider: Callable[[], dict[str, Any]] | None) -> None:
    if page not in PAGE_CHANNELS:
        raise ValueError("unknown page channel")
    if provider is None:
        _snapshot_providers.pop(page, None)
    else:
        _snapshot_providers[page] = provider


def configure_payload_enricher(page: str, enricher: Callable[[dict[str, Any]], dict[str, Any]] | None) -> None:
    """Register optional read-only diagnostics assembled on the page publisher."""
    if page not in PAGE_CHANNELS:
        raise ValueError("unknown page channel")
    if enricher is None:
        _payload_enrichers.pop(page, None)
    else:
        _payload_enrichers[page] = enricher


def _latest_event_id() -> int:
    with engine.connect() as connection:
        value = connection.execute(select(func.max(events.c.id))).scalar_one_or_none()
    return int(value or 0)


def _latest_page_sequence(page: str) -> int:
    with engine.connect() as connection:
        value = connection.execute(
            select(sequences.c.sequence).where(sequences.c.page == page)
        ).scalar_one_or_none()
    return int(value or 0)


def _journal_prune_cutoff(sequence: int) -> int | None:
    """Return an amortized retention cutoff; avoid an OFFSET scan per event."""
    current = max(0, int(sequence))
    if current <= JOURNAL_RETENTION_EVENTS or current % JOURNAL_PRUNE_INTERVAL:
        return None
    return current - JOURNAL_RETENTION_EVENTS


def _active_subscribed_pages() -> frozenset[str]:
    """Poll only journal channels currently requested by local subscribers."""
    return frozenset(
        page
        for _, channels in tuple(_subscribers)
        for page in channels
        if page in PAGE_CHANNELS
    )


def _sequence_gap(last_sequence: int, incoming_sequence: int) -> bool:
    """Detect forward gaps; duplicate or stale frames are not gaps."""
    return incoming_sequence > last_sequence + 1



def _requires_resync(last_sequence: int, incoming_sequence: int, snapshot_required: bool = False) -> bool:
    """Resync on a forward reset marker or a missing forward sequence.

    Duplicate and stale reset markers are redundant once the client has reached
    their sequence, and must not trigger repeated expensive snapshots.
    """
    return bool(
        _sequence_gap(last_sequence, incoming_sequence)
        or (snapshot_required and incoming_sequence > last_sequence)
    )

def _events_after(page: str, cursor_sequence: int, limit: int = 100) -> list[dict[str, Any]]:
    """Read journal rows by their per-page transactionally serialized sequence.

    A global auto-increment ID is not a commit-order cursor: transactions can
    reserve IDs and commit out of order, allowing a tailer to permanently skip
    a late lower-ID commit. Per-page sequence values are advanced under the
    sequence-row write lock in the same transaction as the event insert.
    """
    with engine.connect() as connection:
        rows = connection.execute(
            select(events.c.id, events.c.page, events.c.page_sequence, events.c.event, events.c.data)
            .where(events.c.page == page, events.c.page_sequence > cursor_sequence)
            .order_by(events.c.page_sequence.asc()).limit(limit + 1)
        ).all()
    return [
        {"id": int(row[0]), "page": str(row[1]), "sequence": int(row[2]),
         "event": str(row[3]), "data": row[4] if isinstance(row[4], dict) else {}}
        for row in rows
    ]


def _frame(page: str, event: str, data: dict[str, Any] | None = None, sequence: int | None = None) -> dict[str, Any]:
    return {
        "type": "page_update", "page": page, "event": event,
        "sequence": int(sequence if sequence is not None else _latest_page_sequence(page)),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "data": data if isinstance(data, dict) else {},
    }


def _snapshot_frame(page: str, data: dict[str, Any] | None = None, sequence: int | None = None) -> dict[str, Any]:
    return _frame(page, "SNAPSHOT", data, sequence)


def _snapshot(page: str) -> dict[str, Any]:
    provider = _snapshot_providers.get(page)
    if not callable(provider):
        # A missing worker-local provider is not an authoritative empty page.
        # Signal the client to retain REST recovery and retry synchronization.
        return {"snapshot_status": "UNAVAILABLE"}
    try:
        result = provider()
        if not isinstance(result, dict):
            _log.error("Scanner page snapshot provider returned non-object for %s", page)
            return {"snapshot_status": "UNAVAILABLE"}
        # Snapshot providers may expose datetimes, non-finite metrics, enums, or
        # other Python values. Normalize exactly like incremental journal payloads
        # so a single unserializable field cannot terminate a WebSocket session.
        safe_result = _json_safe(result)
        return safe_result if isinstance(safe_result, dict) else {"snapshot_status": "UNAVAILABLE"}
    except Exception:
        _log.exception("Scanner page snapshot failed for %s", page)
        return {"snapshot_status": "UNAVAILABLE"}


def _consistent_snapshot_frame(page: str, retries: int = 3) -> dict[str, Any]:
    """Capture page data with a sequence baseline that cannot silently skip concurrent pushes.

    Prefer a stable before/after sequence window. If the page is busy for every
    retry, baseline at the sequence read before the final snapshot so queued
    updates remain detectable/replayable rather than claiming a newer cursor.
    """
    attempts = max(1, int(retries))
    last_before = 0
    for _ in range(attempts):
        before = _latest_page_sequence(page)
        last_before = before
        data = _snapshot(page)
        after = _latest_page_sequence(page)
        if before == after:
            return _snapshot_frame(page, data, after)
    # Unstable capture is not authoritative. Keep the cursor at the sequence
    # captured before the final attempt so events published during/after that
    # capture remain eligible for replay instead of being silently skipped.
    return _snapshot_frame(page, {"snapshot_status": "UNAVAILABLE"}, last_before)


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        import math
        return value if math.isfinite(value) else None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [_json_safe(item) for item in value]
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except Exception:
            pass
    return str(value)


@contextmanager
def _page_write_transaction():
    # Keep page-push SQLite writes fail-fast (100ms) even on the isolated DB,
    # and restore the previous connection busy_timeout before returning to pool.
    if engine.dialect.name != "sqlite":
        with engine.begin() as connection:
            yield connection
        return
    with engine.connect() as connection:
        raw = connection.connection.driver_connection
        cursor = raw.cursor()
        try:
            old_timeout = int(cursor.execute("PRAGMA busy_timeout").fetchone()[0])
            cursor.execute("PRAGMA busy_timeout=100")
        finally:
            cursor.close()
        try:
            with connection.begin():
                yield connection
        finally:
            try:
                cursor = raw.cursor()
                try:
                    cursor.execute(f"PRAGMA busy_timeout={old_timeout}")
                finally:
                    cursor.close()
            except Exception:
                connection.invalidate()
                _log.exception("Could not restore page writer busy timeout")


def _persist_page_update(page: str, event: str, data: dict[str, Any]) -> bool:
    """Commit one page event and its sequence atomically in the shared journal.

    Retry once only for a fast SQLite lock failure on the initial UPDATE,
    before any sequence has been allocated. Never retry an insert, prune,
    commit, or ambiguous failure; the caller's durable resync fence covers
    those cases. A full busy-timeout already consumed its waiting budget.
    """
    try:
        # Serialize before acquiring the SQLite write transaction. Use the
        # dialect's own JSON bind processor to preserve the existing format.
        stored_data = data
        if engine.dialect.name == "sqlite":
            processor = events.c.data.type.dialect_impl(engine.dialect).bind_processor(engine.dialect)
            stored_data = literal(processor(data), type_=Text())
    except Exception:
        _log.exception("Could not serialize scanner page update for %s", page)
        return False
    for attempt in range(2):
        started = monotonic()
        initial_update = False
        try:
            with _page_write_transaction() as connection:
                initial_update = True
                row = connection.execute(
                    update(sequences)
                    .where(sequences.c.page == page)
                    .values(sequence=sequences.c.sequence + 1)
                    .returning(sequences.c.sequence)
                ).first()
                initial_update = False
                if row is None:
                    connection.execute(insert(sequences).values(page=page, sequence=0))
                    row = connection.execute(
                        update(sequences)
                        .where(sequences.c.page == page)
                        .values(sequence=sequences.c.sequence + 1)
                        .returning(sequences.c.sequence)
                    ).first()
                next_sequence = int(row[0])
                connection.execute(insert(events).values(
                    page=page, page_sequence=next_sequence, event=event,
                    data=stored_data, created_at=datetime.now(timezone.utc).timestamp(),
                ))
                cutoff_sequence = _journal_prune_cutoff(next_sequence)
                if cutoff_sequence is not None:
                    connection.execute(
                        delete(events).where(
                            events.c.page == page,
                            events.c.page_sequence <= cutoff_sequence,
                        )
                    )
            return True
        except OperationalError as exc:
            original = exc.orig
            code = getattr(original, "sqlite_errorcode", None)
            if (attempt == 0 and initial_update
                    and isinstance(original, sqlite3.OperationalError)
                    and type(code) is int and (code & 0xff) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    and monotonic() - started < 0.25):
                sleep(0.025)  # transaction context already rolled back
                continue
            _log.exception("Could not persist scanner page update for %s", page)
            return False
        except Exception:
            _log.exception("Could not persist scanner page update for %s", page)
            return False
    return False


class _PagePushPublisher:
    """Bounded off-callback writer for durable browser-only page notifications.

    If the queue saturates or a journal write fails, stale deltas for that page
    are fenced and a durable UNAVAILABLE snapshot marker is written. Browsers
    reconnect and obtain the authoritative page snapshot; no update is silently
    treated as a complete state.
    """

    def __init__(self, persist: Callable[[str, str, dict[str, Any]], bool], capacity: int = 256) -> None:
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("page push publisher capacity must be a positive integer")
        self._persist = persist
        self._queue: thread_queue.Queue = thread_queue.Queue(maxsize=capacity)
        self._lock = threading.RLock()
        self._generations: dict[str, int] = {page: 0 for page in PAGE_CHANNELS}
        self._pending_resync: dict[str, int] = {}
        self._thread: threading.Thread | None = None
        self._dropped_updates = 0
        self._persistence_failures = 0
        self._queue_high_watermark = 0
        self._last_serialization_ms = 0.0
        self._max_serialization_ms = 0.0
        self._last_persistence_ms = 0.0
        self._max_persistence_ms = 0.0
        self._stopping = False

    def _start_worker_locked(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            worker = threading.Thread(
                target=self._run, name="scanner-page-push-journal", daemon=True,
            )
            self._thread = worker
            worker.start()

    def _ensure_worker_locked(self) -> None:
        if self._stopping:
            raise RuntimeError("page push publisher is shutting down")
        self._start_worker_locked()

    def _mark_resync_locked(self, page: str) -> int:
        generation = self._generations.get(page, 0) + 1
        self._generations[page] = generation
        self._pending_resync[page] = generation
        return generation

    def publish(self, page: str, event: str, data: dict[str, Any] | None = None) -> bool:
        if page not in PAGE_CHANNELS or event not in {"PATCH", "REMOVE", "SNAPSHOT"}:
            return False
        started = monotonic()
        safe_data = _json_safe(data if isinstance(data, dict) else {})
        elapsed_ms = round((monotonic() - started) * 1000, 3)
        with self._lock:
            self._last_serialization_ms = elapsed_ms
            self._max_serialization_ms = max(self._max_serialization_ms, elapsed_ms)
            if self._stopping:
                self._dropped_updates += 1
                return False
            self._ensure_worker_locked()
            # While a page is fenced, coalesce further updates. The recovery
            # marker forces clients to fetch a fresh snapshot before deltas resume.
            if page in self._pending_resync:
                self._dropped_updates += 1
                return False
            generation = self._generations.get(page, 0)
            try:
                self._queue.put_nowait((page, event, safe_data, generation))
                self._queue_high_watermark = max(self._queue_high_watermark, self._queue.qsize())
                return True
            except thread_queue.Full:
                self._mark_resync_locked(page)
                self._dropped_updates += 1
                return False

    def _persist_timed(self, page: str, event: str, data: dict[str, Any]) -> bool:
        started = monotonic()
        try:
            return bool(self._persist(page, event, data))
        except Exception:
            _log.exception("Page push persistence worker failed")
            return False
        finally:
            with self._lock:
                self._last_persistence_ms = round((monotonic() - started) * 1000, 3)
                self._max_persistence_ms = max(self._max_persistence_ms, self._last_persistence_ms)

    def _persist_pending_resync(self, page: str, generation: int) -> None:
        success = self._persist_timed(page, "SNAPSHOT", {"snapshot_status": "UNAVAILABLE"})
        with self._lock:
            if success:
                if self._pending_resync.get(page) == generation:
                    self._pending_resync.pop(page, None)
            else:
                self._persistence_failures += 1

    def _run(self) -> None:
        while True:
            try:
                item = self._queue.get(timeout=0.25)
            except thread_queue.Empty:
                with self._lock:
                    pending = tuple(self._pending_resync.items())
                    stopping = self._stopping
                for page, generation in pending:
                    self._persist_pending_resync(page, generation)
                if stopping:
                    with self._lock:
                        if self._queue.empty() and not self._pending_resync:
                            return
                continue
            try:
                page, event, data, generation = item
                with self._lock:
                    pending_generation = self._pending_resync.get(page)
                    current_generation = self._generations.get(page, 0)
                if pending_generation is not None:
                    # The event was queued before overflow/failure. Do not commit
                    # stale deltas after the recovery marker.
                    self._persist_pending_resync(page, pending_generation)
                    continue
                if generation != current_generation:
                    continue
                enricher = _payload_enrichers.get(page) if event == "PATCH" else None
                if enricher is not None:
                    try:
                        data = _json_safe(enricher(data))
                    except Exception:
                        # Optional diagnostics must not kill the writer or delay the scanner.
                        _log.exception("Page telemetry enrichment failed for %s", page)
                if not self._persist_timed(page, event, data):
                    with self._lock:
                        self._persistence_failures += 1
                        self._mark_resync_locked(page)
            finally:
                self._queue.task_done()

    def close(self, timeout_seconds: float = 8.0) -> None:
        """Stop accepting updates and drain queued events/resync markers.

        A failed durable marker keeps the worker alive and makes shutdown fail
        visibly; queued browser updates are never silently discarded at exit.
        """
        timeout = float(timeout_seconds)
        if timeout <= 0:
            raise ValueError("page push shutdown timeout must be positive")
        with self._lock:
            self._stopping = True
            has_work = not self._queue.empty() or bool(self._pending_resync)
            if has_work:
                self._start_worker_locked()
            worker = self._thread
        if worker is None:
            return
        worker.join(timeout=timeout)
        if worker.is_alive():
            raise TimeoutError(
                "page push journal publisher did not drain before shutdown deadline"
            )
        with self._lock:
            if self._queue.unfinished_tasks:
                raise RuntimeError("page push publisher stopped with unfinished queue tasks")
            if self._pending_resync:
                raise RuntimeError("page push publisher stopped with pending resync markers")

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "queue_depth": self._queue.qsize(),
                "queue_capacity": self._queue.maxsize,
                "queue_high_watermark": self._queue_high_watermark,
                "last_serialization_ms": self._last_serialization_ms,
                "max_serialization_ms": self._max_serialization_ms,
                "last_persistence_ms": self._last_persistence_ms,
                "max_persistence_ms": self._max_persistence_ms,
                "dropped_or_coalesced_updates": self._dropped_updates,
                "persistence_failures": self._persistence_failures,
                "pending_resync_pages": sorted(self._pending_resync),
                "worker_alive": bool(self._thread and self._thread.is_alive()),
            }


_page_push_publisher = _PagePushPublisher(_persist_page_update, capacity=256)


def publish_page_update(page: str, event: str, data: dict[str, Any] | None = None) -> bool:
    """Enqueue a browser-only update; journal I/O never runs on scanner callbacks."""
    return _page_push_publisher.publish(page, event, data)


def page_push_publisher_snapshot() -> dict[str, Any]:
    """Expose bounded publisher health without exposing page payloads."""
    return _page_push_publisher.snapshot()


def close_page_push_publisher(timeout_seconds: float = 8.0) -> None:
    """Drain the process-local page journal writer during ASGI shutdown."""
    _page_push_publisher.close(timeout_seconds=timeout_seconds)


def publish_collection_change(
    page: str, collection: str, operation: str, key_field: str,
    *, key: str | int | None = None, item: dict[str, Any] | None = None,
) -> None:
    """Publish a validated keyed ADD/UPDATE/DELETE through the page PATCH channel."""
    op = str(operation or "").strip().upper()
    reserved = {"__proto__", "prototype", "constructor"}
    if (
        page not in PAGE_CHANNELS
        or not isinstance(collection, str) or not collection.strip()
        or not isinstance(key_field, str) or not key_field.strip()
        or collection in reserved or key_field in reserved
        or op not in {"ADD", "UPDATE", "DELETE"}
    ):
        return
    if op in {"ADD", "UPDATE"} and not isinstance(item, dict):
        return
    stable_key = key if key is not None else (item.get(key_field) if isinstance(item, dict) else None)
    if isinstance(stable_key, bool) or not isinstance(stable_key, (str, int)) or not str(stable_key).strip():
        return
    if op == "ADD" and (not isinstance(item, dict) or key_field not in item):
        return
    if isinstance(item, dict) and key_field in item and str(item[key_field]) != str(stable_key):
        return
    mutation: dict[str, Any] = {
        "collection": collection, "operation": op, "key_field": key_field, "key": stable_key,
    }
    if isinstance(item, dict):
        mutation["item"] = item
    publish_page_update(page, "PATCH", {"collection_changes": [mutation]})


async def _journal_dispatch_loop() -> None:
    global _dispatch_ready
    # Per-page cursors avoid relying on database identity IDs as commit order.
    # Each page sequence is serialized by its sequence row in publish_page_update.
    cursors: dict[str, int] = {page: 0 for page in PAGE_CHANNELS}
    # Start from zero, not a "latest" baseline. The latest sequence can
    # include committed events not yet fetched; skipping to it on dispatcher
    # startup loses those events for subscribers joining during the startup
    # window. Replay retained rows, and let per-subscriber snapshots bridge
    # retention gaps.
    if _dispatch_ready is not None:
        _dispatch_ready.set()
    while _subscribers:
        progressed = False
        try:
            active_pages = _active_subscribed_pages()
            for page in active_pages:
                rows = await _page_tail_executor.run(_events_after, page, cursors.get(page, 0), timeout=2.0)
                overflow_cursors = {}
                for row in rows:
                    sequence = row["sequence"]
                    # Keep this page cursor monotonic and only advance after the
                    # committed row has been fetched and processed.
                    if sequence <= cursors.get(page, 0):
                        continue
                    cursors[page] = sequence
                    progressed = True
                    frame = {
                        "type": "page_update", "page": row["page"],
                        "event": row["event"], "sequence": sequence,
                        "generated_at": datetime.now(timezone.utc).isoformat(),
                        "data": row["data"],
                    }
                    for queue, channels in tuple(_subscribers):
                        if page not in channels:
                            continue
                        if queue.full():
                            # Read each page cursor at most once per fetched
                            # journal batch, not once per slow browser. No await
                            # between clearing and enqueueing recovery markers.
                            for subscribed_page in channels:
                                if subscribed_page not in overflow_cursors:
                                    overflow_cursors[subscribed_page] = await _latest_sequence_or_resync(subscribed_page)
                            # Subscription changes can race the read above.
                            if (queue, channels) not in _subscribers:
                                continue
                            while not queue.empty():
                                try:
                                    queue.get_nowait()
                                except asyncio.QueueEmpty:
                                    break
                            for subscribed_page in channels:
                                queue.put_nowait({
                                    "type": "page_update", "page": subscribed_page,
                                    "event": "SNAPSHOT_REQUIRED", "sequence": overflow_cursors[subscribed_page],
                                    "generated_at": datetime.now(timezone.utc).isoformat(), "data": {},
                                })
                        else:
                            queue.put_nowait(frame)
            if not progressed:
                await asyncio.sleep(DISPATCH_POLL_SECONDS)
        except asyncio.CancelledError:
            raise
        except (ReadExecutorBusy, ReadExecutorTimeout):
            await asyncio.sleep(DISPATCH_POLL_SECONDS)
        except Exception:
            _log.exception("Scanner page WebSocket journal poll failed")
            await asyncio.sleep(DISPATCH_POLL_SECONDS)


async def _subscribe_local() -> asyncio.Queue:
    global _dispatch_task, _dispatch_loop, _dispatch_ready
    loop = asyncio.get_running_loop()
    if _dispatch_task is not None and _dispatch_loop is not loop:
        _dispatch_task.cancel()
        _dispatch_task = None
        _subscribers.clear()
    queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_SIZE)
    _subscribers.add((queue, frozenset()))
    _dispatch_loop = loop
    if _dispatch_task is None or _dispatch_task.done():
        _dispatch_ready = asyncio.Event()
        _dispatch_task = loop.create_task(_journal_dispatch_loop())
    ready = _dispatch_ready
    try:
        if ready is not None:
            await ready.wait()
    except BaseException:
        await _unsubscribe_local(queue)
        raise
    return queue


RESYNC_FORCE_SEQUENCE = (1 << 53) - 1


async def _latest_sequence_or_resync(page: str) -> int:
    """Read the durable cursor off-loop; force recovery if the DB is unavailable."""
    try:
        return await _page_cursor_executor.run(_latest_page_sequence, page, timeout=1.0)
    except (ReadExecutorBusy, ReadExecutorTimeout):
        return RESYNC_FORCE_SEQUENCE
    except Exception:
        _log.exception("Could not read page sequence for %s; forcing snapshot recovery", page)
        # SNAPSHOT_REQUIRED is interpreted server-side. This sentinel is never
        # sent to the browser; it only guarantees the server treats the marker
        # as newer than its per-connection cursor.
        return RESYNC_FORCE_SEQUENCE


def _replace_subscriber_channels(
    queue: asyncio.Queue, channels: frozenset[str],
) -> frozenset[str]:
    previous = frozenset()
    for entry in tuple(_subscribers):
        if entry[0] is queue:
            previous = entry[1]
            _subscribers.discard(entry)
    _subscribers.add((queue, channels))
    newly_activated = channels - previous
    if newly_activated and not queue.empty():
        # Clearing a mixed-channel backlog requires recovery for every active
        # channel, not just the newly activated one.
        while not queue.empty():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        return channels
    return newly_activated


async def _set_channels_async(
    queue: asyncio.Queue, channels: frozenset[str],
) -> None:
    """Update subscriptions without performing synchronous database I/O on ASGI."""
    pages_to_recover = _replace_subscriber_channels(queue, channels)
    markers = {page: await _latest_sequence_or_resync(page) for page in pages_to_recover}
    if (queue, channels) not in _subscribers:
        return
    if queue.qsize() + len(markers) > queue.maxsize:
        while not queue.empty():
            queue.get_nowait()
        # The mixed backlog was discarded, so recover every subscribed page.
        markers = {page: markers.get(page, RESYNC_FORCE_SEQUENCE) for page in channels}
    for page, sequence in markers.items():
        queue.put_nowait({
            "type": "page_update", "page": page, "event": "SNAPSHOT_REQUIRED",
            "sequence": sequence,
            "generated_at": datetime.now(timezone.utc).isoformat(), "data": {},
        })


def _set_channels(queue: asyncio.Queue, channels: frozenset[str]) -> None:
    """Synchronous compatibility helper for unit tests and local callers."""
    pages_to_recover = _replace_subscriber_channels(queue, channels)
    for page in pages_to_recover:
        try:
            sequence = _latest_page_sequence(page)
        except Exception:
            _log.exception("Could not read page sequence for %s; forcing snapshot recovery", page)
            sequence = RESYNC_FORCE_SEQUENCE
        queue.put_nowait({
            "type": "page_update", "page": page, "event": "SNAPSHOT_REQUIRED",
            "sequence": sequence,
            "generated_at": datetime.now(timezone.utc).isoformat(), "data": {},
        })

async def _unsubscribe_local(queue: asyncio.Queue) -> None:
    global _dispatch_task, _dispatch_loop, _dispatch_ready
    for entry in tuple(_subscribers):
        if entry[0] is queue:
            _subscribers.discard(entry)
    task = _dispatch_task
    if not _subscribers and task is not None:
        # Let the journal tailer observe the empty subscriber set and exit
        # naturally. Cancelling a task while it awaits asyncio.to_thread()
        # can cancel Starlette's TestClient portal during WebSocket teardown.
        try:
            # asyncio.wait observes task completion without propagating the
            # dispatcher's CancelledError into this WebSocket teardown handler.
            # shield()+wait_for() still forwards CancelledError when the
            # dispatcher itself is cancelled, which previously escaped ASGI.
            done, _ = await asyncio.wait({task}, timeout=1.0)
            if not done:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            elif task.cancelled():
                # Consume cancellation from a task already cancelled elsewhere.
                await asyncio.gather(task, return_exceptions=True)
            else:
                task.exception()  # consume any dispatcher failure
        finally:
            if _dispatch_task is task and not _subscribers:
                _dispatch_task = None
                _dispatch_loop = None
                _dispatch_ready = None


async def _restart_event_waiter(queue: asyncio.Queue, event_task: asyncio.Task, page_to_reset: str) -> asyncio.Task:
    preserved: list[dict[str, Any]] = []
    if event_task.done() and not event_task.cancelled():
        try:
            consumed = event_task.result()
            if isinstance(consumed, dict) and consumed.get("page") != page_to_reset:
                preserved.append(consumed)
        except Exception:
            pass
    else:
        event_task.cancel()
        await asyncio.gather(event_task, return_exceptions=True)
    while not queue.empty():
        try:
            queued = queue.get_nowait()
        except asyncio.QueueEmpty:
            break
        if isinstance(queued, dict) and queued.get("page") != page_to_reset:
            preserved.append(queued)
    overflowed = False
    for frame in preserved:
        try:
            queue.put_nowait(frame)
        except asyncio.QueueFull:
            overflowed = True
            break
    if overflowed:
        # Do not silently lose preserved cross-page frames while restarting
        # the waiter. The only safe recovery after backlog overflow is a
        # snapshot marker for every channel currently active on this queue.
        active_pages = frozenset()
        for subscriber_queue, channels in tuple(_subscribers):
            if subscriber_queue is queue:
                active_pages = channels
                break
        while not queue.empty():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        for page in active_pages or frozenset({page_to_reset}):
            try:
                queue.put_nowait({
                    "type": "page_update", "page": page, "event": "SNAPSHOT_REQUIRED",
                    "sequence": await _latest_sequence_or_resync(page),
                    "generated_at": datetime.now(timezone.utc).isoformat(), "data": {},
                })
            except asyncio.QueueFull:
                # Queue is sized for all channels; if that assumption changes,
                # recovery remains explicit for the markers already enqueued.
                _log.warning("Page Push recovery marker queue overflow for %s", page)
                break
    return asyncio.create_task(queue.get())


def _normalize_origin(value: str) -> tuple[str, str, int] | None:
    """Parse an origin into a canonical scheme/host/effective-port tuple."""
    try:
        parsed = urlparse(str(value).strip())
        if (
            parsed.scheme.lower() not in {"http", "https"}
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path not in {"", "/"}
            or parsed.query
            or parsed.fragment
        ):
            return None
        port = parsed.port
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    host = parsed.hostname.rstrip(".").lower()
    if not host:
        return None
    effective_port = port if port is not None else (443 if scheme == "https" else 80)
    if not 1 <= effective_port <= 65535:
        return None
    return scheme, host, effective_port


def _origin_allowed(websocket: WebSocket) -> bool:
    origin = str(websocket.headers.get("origin") or "").strip()
    # Non-browser clients may omit Origin. Browser-supplied values are checked
    # strictly against configured authorities below.
    if not origin:
        return True
    requested = _normalize_origin(origin)
    if requested is None:
        return False
    configured = {
        normalized
        for value in os.getenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "").split(",")
        if (normalized := _normalize_origin(value.strip())) is not None
    }
    scheme, host, _port = requested
    same_origin = None
    ws_url = getattr(websocket, "url", None)
    ws_netloc = getattr(ws_url, "netloc", None) if ws_url is not None else None
    if ws_netloc:
        ws_scheme = "https" if getattr(ws_url, "scheme", "") == "wss" else "http"
        same_origin = _normalize_origin(f"{ws_scheme}://{ws_netloc}")
    return (
        requested == same_origin
        or requested in configured
        or (scheme in {"http", "https"} and host in {"localhost", "127.0.0.1", "::1"})
    )


@router.websocket("/ws/page-updates")
async def page_updates(websocket: WebSocket) -> None:
    if not _origin_allowed(websocket):
        origin = str(websocket.headers.get("origin") or "").strip()
        try:
            parsed_origin = urlparse(origin)
            origin_scheme = parsed_origin.scheme.lower()[:16] or "none"
            origin_host = (parsed_origin.hostname or "none").lower()[:253]
            # The allowlist compares scheme + netloc, so an explicit port is
            # operationally relevant and safe to log separately.
            origin_port = parsed_origin.port
        except ValueError:
            origin_scheme = "invalid"
            origin_host = "invalid"
            origin_port = "invalid"
        # Log only parsed origin components. Never include the raw Origin
        # header, which may contain paths, query strings, or user-supplied secrets.
        requested = _normalize_origin(origin)
        configured_raw = os.getenv("SCANNER_PAGE_WS_ALLOWED_ORIGINS", "")
        configured = sorted({
            (scheme, host[:253], port)
            for value in configured_raw.split(",")
            if (normalized := _normalize_origin(value.strip())) is not None
            for scheme, host, port in (normalized,)
        })
        # Bound diagnostic output and never log raw header or allowlist values.
        normalized_requested = (requested[0], requested[1][:253], requested[2]) if requested else None
        _log.warning(
            "Rejected scanner page WebSocket origin scheme=%r host=%r port=%r "
            "normalized=%r configured_origins=%r configured_count=%d policy_env_present=%r",
            origin_scheme,
            origin_host,
            origin_port,
            normalized_requested,
            configured[:16],
            len(configured),
            bool(configured_raw.strip()),
        )
        await websocket.close(code=1008)
        return
    await websocket.accept()
    queue = await _subscribe_local()
    channels: frozenset[str] = frozenset()
    client_sequences: dict[str, int] = {}
    commands = _CommandBudget()
    try:
        await _send_page_json(websocket, {
            "type": "connected", "server_time": datetime.now(timezone.utc).isoformat(),
            "available_pages": sorted(PAGE_CHANNELS),
        })
        receive_task = asyncio.create_task(websocket.receive_text())
        event_task = asyncio.create_task(queue.get())
        try:
            while True:
                done, _ = await asyncio.wait(
                    {receive_task, event_task}, timeout=HEARTBEAT_SECONDS,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    await _send_page_json(websocket, {
                        "type": "heartbeat", "server_time": datetime.now(timezone.utc).isoformat(),
                        "subscribed_pages": sorted(channels),
                    })
                    continue
                if event_task in done:
                    frame = event_task.result()
                    page = str(frame.get("page") or "") if isinstance(frame, dict) else ""
                    if page in channels:
                        sequence = int(frame.get("sequence") or 0)
                        last = client_sequences.get(page, 0)
                        if _requires_resync(last, sequence, frame.get("event") == "SNAPSHOT_REQUIRED"):
                            snapshot_frame = await _bounded_snapshot(page)
                            sequence = int(snapshot_frame.get("sequence") or 0)
                            await _send_page_json(websocket, snapshot_frame)
                            client_sequences[page] = sequence
                        elif sequence > last:
                            await _send_page_json(websocket, frame)
                            client_sequences[page] = sequence
                    event_task = asyncio.create_task(queue.get())
                if receive_task in done:
                    raw = receive_task.result()
                    if not commands.accept(raw):
                        raise _BrowserOverload("browser command budget exceeded")
                    receive_task = asyncio.create_task(websocket.receive_text())
                    try:
                        message = json.loads(raw)
                    except (TypeError, ValueError):
                        await _send_page_json(websocket, {"type": "error", "code": "INVALID_JSON"})
                        continue
                    if not isinstance(message, dict) or message.get("action") not in {"subscribe", "unsubscribe", "resync"}:
                        await _send_page_json(websocket, {"type": "error", "code": "INVALID_ACTION"})
                        continue
                    page = str(message.get("page") or "")
                    if page not in PAGE_CHANNELS:
                        await _send_page_json(websocket, {"type": "error", "code": "UNKNOWN_PAGE"})
                        continue
                    if message["action"] == "subscribe":
                        channels = frozenset((*channels, page))
                        await _set_channels_async(queue, channels)
                        event_task = await _restart_event_waiter(queue, event_task, page)
                        initial_frame = await _bounded_snapshot(page)
                        await _send_page_json(websocket, initial_frame)
                        client_sequences[page] = int(initial_frame.get("sequence") or 0)
                        continue
                    elif message["action"] == "unsubscribe":
                        channels = frozenset(item for item in channels if item != page)
                        await _set_channels_async(queue, channels)
                        client_sequences.pop(page, None)
                        await _send_page_json(websocket, {"type": "unsubscribed", "page": page})
                        continue
                    elif page not in channels:
                        await _send_page_json(websocket, {"type": "error", "code": "NOT_SUBSCRIBED"})
                        continue
                    else:
                        event_task = await _restart_event_waiter(queue, event_task, page)
                    snapshot_frame = await _bounded_snapshot(page)
                    sequence = int(snapshot_frame.get("sequence") or 0)
                    await _send_page_json(websocket, snapshot_frame)
                    client_sequences[page] = sequence
        finally:
            receive_task.cancel()
            event_task.cancel()
            await asyncio.gather(receive_task, event_task, return_exceptions=True)
    except WebSocketDisconnect:
        pass
    except (ReadExecutorBusy, ReadExecutorTimeout, TimeoutError, _BrowserOverload):
        try:
            await asyncio.wait_for(websocket.close(code=1013), timeout=.25)
        except Exception:
            pass
    finally:
        await _unsubscribe_local(queue)

