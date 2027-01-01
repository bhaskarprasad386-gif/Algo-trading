"""Durable append-only journal for accepted Shared Index Runner observations."""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
import heapq
import os
import sqlite3
from itertools import islice
from math import isfinite
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import monotonic, monotonic_ns, perf_counter, sleep, time_ns
from typing import Any, Iterable

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.bounded_buffer import BufferPriority
from app.market_data.contracts import MarketDataRecord
from app.market_data.ingestion import BoundedMarketDataIngestor
from app.market_data.persistence import DailySQLiteMarketDataRepository
from app.market_data.daily_shard_catalog import _record_date, shard_path
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder
from app.market_data.shared_index_admission_continuation import AdmissionTicket
from app.market_data.shared_replay_roster import ROSTER_VERSION, identity as roster_identity, ReplayRosterError


def _enable_sqlite_wal(connection: sqlite3.Connection, *, timeout_seconds: float = 5.0) -> None:
    """Enable WAL with bounded retry when peer processes initialize together.

    SQLite may return SQLITE_BUSY immediately for PRAGMA journal_mode even
    when the connection has a busy timeout. Retry only lock contention; all
    other operational errors remain fail-closed.
    """
    if timeout_seconds < 0:
        raise ValueError("timeout_seconds must be non-negative")
    connection.execute("PRAGMA busy_timeout=5000")
    deadline = monotonic() + timeout_seconds
    while True:
        try:
            row = connection.execute("PRAGMA journal_mode=WAL").fetchone()
            if row is None or str(row[0]).lower() != "wal":
                raise RuntimeError("SQLite refused WAL journal mode")
            return
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if not any(token in message for token in ("database is locked", "database table is locked", "database schema is locked")):
                raise
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise
            sleep(min(0.025, remaining))


class _SerializedJournalRepository:
    """Serialize queued writer batches and synchronous overflow fallback writes."""

    def __init__(self, repository: DailySQLiteMarketDataRepository) -> None:
        self.repository = repository
        self._lock = Lock()

    def write_batch(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        with self._lock:
            return self.repository.write_batch(records, ingested_at_ns=ingested_at_ns)

    def write_observation_if_identity_absent(
        self,
        record: HistoricalRecord,
        *,
        receive_identity_ns: int,
        provider_session_id: str | None = None,
        provider_sequence_number: int | None = None,
        ingested_at_ns: int = 0,
    ) -> bool:
        """Commit callback identity + event atomically under the journal writer lock."""
        with self._lock:
            return self.repository.write_observation_if_identity_absent(
                record,
                receive_identity_ns=receive_identity_ns,
                provider_session_id=provider_session_id,
                provider_sequence_number=provider_sequence_number,
                ingested_at_ns=ingested_at_ns,
            )

    def write_observations_if_identity_absent_batch(self, observations):
        """Serialize ordered batch persistence against replay and shutdown reads."""
        with self._lock:
            return self.repository.write_observations_if_identity_absent_batch(observations)

    def checkpoint(self, *, mode: str = "PASSIVE", opened_only: bool = False):
        with self._lock:
            return self.repository.checkpoint(mode=mode, opened_only=opened_only)

    def stats(self):
        # Repository counters have their own short lock and perform no disk I/O.
        # Do not queue health readers behind full historical replay or writes.
        return self.repository.stats()

    @contextmanager
    def _read_catalog(self):
        catalog = getattr(self.repository, "catalog", None)
        factory = getattr(catalog, "read_only_view", None)
        if callable(factory):
            with factory() as ro_catalog:
                yield ro_catalog
            return
        with self._lock:
            yield catalog

    def read_events(
        self,
        *,
        instrument: str,
        after_timestamp_ns: int = 0,
        after_sequence: int | None = None,
        through_timestamp_ns: int | None = None,
        limit: int = 1000,
    ) -> tuple[HistoricalRecord, ...]:
        if not instrument.strip():
            raise ValueError("instrument is required")
        if isinstance(after_timestamp_ns, bool) or after_timestamp_ns < 0:
            raise ValueError("after_timestamp_ns cannot be negative")
        if after_sequence is not None and (
            isinstance(after_sequence, bool)
            or not isinstance(after_sequence, int)
            or after_sequence < 0
        ):
            raise ValueError("after_sequence must be a non-negative integer")
        if through_timestamp_ns is not None and through_timestamp_ns < after_timestamp_ns:
            raise ValueError("through_timestamp_ns cannot precede cursor")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 10000:
            raise ValueError("limit must be between 1 and 10000")
        with self._read_catalog() as catalog:
            iterator = catalog.iter_records(
                source=SharedIndexObservationJournal.SOURCE,
                instrument=instrument,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
                start_ns=after_timestamp_ns if after_sequence is not None else after_timestamp_ns + 1,
                end_ns=through_timestamp_ns,
            )
            rows = []
            for record in iterator:
                if after_sequence is not None and record.timestamp_ns == after_timestamp_ns:
                    # Legacy rows with no sequence sort before journal-arrival
                    # sequenced rows; only return the strict suffix of cursor.
                    if record.sequence is None or record.sequence <= after_sequence:
                        continue
                rows.append(record)
                if len(rows) >= limit:
                    break
            return tuple(rows)

    def instruments(self) -> tuple[str, ...]:
        """List instruments represented in the durable observation stream."""
        with self._read_catalog() as catalog:
            return catalog.instruments(
                source=SharedIndexObservationJournal.SOURCE,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
            )

    def read_all_arrivals(
        self, *, after_sequence: int = 0, limit: int = 1000,
    ) -> tuple[HistoricalRecord, ...]:
        """Merge bounded per-instrument arrival pages into one global cursor order."""
        if isinstance(after_sequence, bool) or not isinstance(after_sequence, int) or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 10000:
            raise ValueError("limit must be between 1 and 10000")
        with self._read_catalog() as catalog:
            return tuple(catalog.iter_all_records_by_sequence(
                source=SharedIndexObservationJournal.SOURCE,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
                after_sequence=after_sequence,
                limit=limit,
            ))

    def max_sequence(self, *, instrument: str) -> int:
        with self._read_catalog() as catalog:
            return catalog.max_sequence(
                source=SharedIndexObservationJournal.SOURCE,
                instrument=instrument,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
            )

    def max_sequence_all(self) -> int:
        with self._read_catalog() as catalog:
            return catalog.max_sequence_for_stream(
                source=SharedIndexObservationJournal.SOURCE,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
            )

    def read_arrivals(self, *, instrument: str, after_sequence: int = 0, limit: int = 1000) -> tuple[HistoricalRecord, ...]:
        if not instrument.strip():
            raise ValueError("instrument is required")
        with self._read_catalog() as catalog:
            return tuple(catalog.iter_records_by_sequence(
                source=SharedIndexObservationJournal.SOURCE,
                instrument=instrument,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
                after_sequence=after_sequence,
                limit=limit,
            ))

    def close(self) -> None:
        with self._lock:
            self.repository.close()


class SharedIndexObservationJournal:
    """Persist broker observations independently from the latest-value cache.

    The journal stores one source-timestamped event per accepted instrument
    observation. Queue admission uses critical backpressure; saturation is
    surfaced to the state observer counter instead of silently evicting an
    older observation. SQLite WAL batches are drained on shutdown.
    """

    SOURCE = "shared-index-runner"
    TIMEFRAME = "tick"

    def __init__(
        self,
        path: str,
        *,
        queue_capacity: int = 10000,
        batch_size: int = 250,
        flush_seconds: float = 0.25,
        put_timeout_seconds: float = 2.0,
        profile_callback: Any | None = None,
        admission_batch_size: int = 64,
        admission_batch_wait_seconds: float = 0.0005,
        spool_path: str | None = None,
        spool_max_bytes: int = 1024 * 1024 * 1024,
        spool_batch_size: int = SharedIndexSpoolRecorder.DEFAULT_COMMIT_BATCH_SIZE,
        spool_batch_wait_seconds: float = SharedIndexSpoolRecorder.DEFAULT_COMMIT_BATCH_WAIT_SECONDS,
        spool_append_queue_capacity: int = 4096,
        spool_append_batch_wait_seconds: float = SharedIndexSpoolRecorder.DEFAULT_APPEND_BATCH_WAIT_SECONDS,
        spool_checkpoint_interval_seconds: float = 0.0,
        spool_checkpoint_max_frames: int = SharedIndexSpoolRecorder.DEFAULT_CHECKPOINT_MAX_FRAMES,
        spool_segmented: bool = False,
        _spool_exclusive_append: bool = False,
        _spool_live_only: bool = False,
        spool_segment_bytes: int = 16 * 1024 * 1024,
        external_replay_enabled: bool = False,
        _startup_progress: Any | None = None,
    ) -> None:
        # Private spawned-recorder handshake: announce a stage before entering
        # potentially expensive storage work. No progress message is a ready ACK.
        progress = _startup_progress if _startup_progress is not None else lambda _stage: None
        if (type(_spool_live_only) is not bool
                or (_spool_live_only and (not spool_path or not _spool_exclusive_append
                                         or external_replay_enabled))):
            raise ValueError("live-only sequence allocation requires exclusive non-replay spool")
        if spool_segmented and (not spool_path or not external_replay_enabled):
            raise ValueError("segmented spool requires durable spool and external replay")
        if not str(path).strip():
            raise ValueError("journal path is required")
        progress("OPEN_REPOSITORY")
        self.repository = DailySQLiteMarketDataRepository(
            str(path),
            synchronous="FULL",
            shared_replay_receipts=external_replay_enabled,
            # Spool mode uses a bounded independent PASSIVE checkpoint worker.
            # SQLite auto-checkpoint otherwise runs synchronously in the very
            # FULL-sync event commit whose latency scanners are qualifying.
            wal_autocheckpoint=0 if spool_path is not None else 1000,
            # Opt in only for isolated live-only journal shards. Populated
            # legacy shards are provisioned explicitly while offline.
            new_callback_receive_floor_index=_spool_live_only,
        )
        # Committed-prefix external readers and explicitly live-only recorder
        # children never depend on the exact reservation watermark. Internal
        # cursor consumers retain their current behavior. No replay is enabled.
        # Use the allocator's existing 4096-ID hard cap for these modes.
        # This amortizes a separate FULL-sync ledger transaction over four
        # times as many observations; unused sequence IDs are still burned on
        # restart/competing reservation, never reused or published as rows.
        self._sequence_reservation_block = (
            4096 if spool_path is not None and (external_replay_enabled or _spool_live_only)
            and spool_checkpoint_interval_seconds == SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
            else 1
        )
        self._serialized_repository = _SerializedJournalRepository(self.repository)
        self.ingestor = BoundedMarketDataIngestor(
            self._serialized_repository,
            max_queue=queue_capacity,
            batch_size=batch_size,
            flush_seconds=flush_seconds,
            put_timeout_seconds=put_timeout_seconds,
            record_source=self.SOURCE,
        )
        if isinstance(admission_batch_size, bool) or not isinstance(admission_batch_size, int) or admission_batch_size < 1:
            raise ValueError("admission_batch_size must be a positive integer")
        if (
            isinstance(admission_batch_wait_seconds, bool)
            or not isinstance(admission_batch_wait_seconds, (int, float))
            or not isfinite(admission_batch_wait_seconds)
            or admission_batch_wait_seconds < 0
        ):
            raise ValueError("admission_batch_wait_seconds must be a finite non-negative number")
        self._closed = False
        self._closing = False
        # Serialize concurrent close callers so shared workers and SQLite handles
        # are drained and closed exactly once.
        self._close_lock = Lock()
        self._overflow_fallback_writes = 0
        self._overflow_fallback_errors = 0
        self._sequence_lock = Lock()
        # In-process commit notifications are only wakeup hints. The journal
        # and persisted consumer checkpoint remain authoritative; other
        # processes still require periodic replay polling.
        self._commit_notification_lock = Lock()
        self._commit_wakeups: set[Event] = set()
        self._commit_generation = 0
        self._local_committed_sequence = 0
        self._mode_lock = Lock()
        self._write_mode: str | None = None
        self._admission_queue: Queue[dict[str, Any]] = Queue(maxsize=queue_capacity)
        self._admission_pending: deque[dict[str, Any]] = deque()
        self._admission_batch_size = admission_batch_size
        self._admission_batch_wait_seconds = float(admission_batch_wait_seconds)
        self._admission_put_timeout_seconds = float(put_timeout_seconds)
        self._admission_lock = Lock()
        self._admission_metrics_lock = Lock()
        self._admission_thread: Thread | None = None
        self._admission_stop = Event()
        self._admission_failed_error: str | None = None
        self._admission_in_flight = 0
        self._admission_metrics = {
            "batches": 0, "records": 0, "inserted": 0, "duplicates": 0,
            "queue_overflows": 0, "queue_high_watermark": 0, "queue_wait_total_ns": 0, "queue_wait_max_ns": 0,
            "commit_total_ns": 0, "commit_max_ns": 0, "max_batch_size": 0,
            "phases": {},
        }
        self._external_profile_callback = profile_callback
        # Consumer progress is stored separately from daily event shards.
        # A single small FULL-sync database gives checkpoints a stable home
        # across trading-day shard rotation and process restarts.
        self._consumer_checkpoint_path = f"{path}.consumer-checkpoints.sqlite3"
        self._consumer_checkpoint_lock = Lock()
        self._consumer_checkpoint_metrics = {
            "loads": 0, "saves": 0, "errors": 0,
            "save_writes": 0, "save_noops": 0,
            "lock_wait_total_ns": 0, "lock_wait_max_ns": 0,
            "operation_total_ns": 0, "operation_max_ns": 0,
        }
        progress("OPEN_CONSUMER_CHECKPOINTS")
        self._consumer_checkpoint_db = sqlite3.connect(
            self._consumer_checkpoint_path, timeout=5.0, check_same_thread=False
        )
        _enable_sqlite_wal(self._consumer_checkpoint_db)
        self._consumer_checkpoint_db.execute("PRAGMA synchronous=FULL")
        self._consumer_checkpoint_db.execute(
            """
            CREATE TABLE IF NOT EXISTS shared_index_consumer_checkpoints (
                consumer_name TEXT PRIMARY KEY,
                sequence INTEGER NOT NULL CHECK(sequence >= 0),
                updated_at_ns INTEGER NOT NULL
            )
            """
        )
        self._consumer_checkpoint_db.commit()
        progress("OPEN_SEQUENCE_COORDINATOR")
        self._sequence_coordinator = SQLiteArrivalSequenceCoordinator(
            path, profile_callback=self._record_admission_phase, synchronous="FULL"
        )
        if hasattr(self.repository.catalog, "set_checkpoint_stream_identity"):
            self.repository.catalog.set_checkpoint_stream_identity(
                self._sequence_coordinator.stream_identity
            )
        # Reuse the existing startup watermark scan, retaining per-shard maxima
        # for the opt-in external committed-prefix export. No replay SQL is run
        # by the publisher or the hot callback lane.
        progress("SCAN_SEQUENCE_WATERMARKS")
        persisted_receive_floor = None
        if _spool_live_only:
            baseline, persisted_receive_floor = self.repository.catalog.read_live_startup_watermarks(
                source=self.SOURCE, timeframe=self.TIMEFRAME,
                coordinator=self._sequence_coordinator,
            )
        else:
            baseline = self.repository.catalog.shard_sequence_watermarks(
                source=self.SOURCE, timeframe=self.TIMEFRAME,
                coordinator=self._sequence_coordinator,
            )
        self._startup_watermark_report = getattr(
            self.repository.catalog, "_last_startup_watermark_report", None
        )
        if persisted_receive_floor is None and isinstance(self._startup_watermark_report, dict):
            persisted_receive_floor = self._startup_watermark_report.get("receive_maximum")
        self._sequence_coordinator.ensure_at_least(
            source=self.SOURCE, timeframe=self.TIMEFRAME, minimum=max(baseline.values(), default=0),
        )
        self._journal_base = Path(path).resolve()
        self._external_replay_enabled = external_replay_enabled
        self._external_manifest_failed = external_replay_enabled and len(baseline) > 366
        self._external_committed_shards = {}
        self._external_committed_sequence = max(baseline.values(), default=0)
        self._external_roster_valid = False
        self._external_roster_storage_fault = False
        self._external_roster = {}
        if external_replay_enabled:
            progress("INITIALIZE_REPLAY_ROSTER")
            inventory = {}
            try:
                for shard, maximum in baseline.items():
                    floor = self.repository.catalog.shared_replay_proof_floor(shard)
                    if floor is None or floor > maximum:
                        self._external_manifest_failed = True
                        break
                    value = roster_identity(shard, floor)
                    inventory[shard.name] = (maximum, value)
                    if maximum:
                        self._external_committed_shards[shard.name] = (maximum, *value)
            except (OSError, ReplayRosterError):
                self._external_manifest_failed = True
            # Opt-in proof mode must persist its inventory before accepting
            # writes. A known lost shard poisons replay durably, not admission.
            self._external_roster_valid, self._external_roster = (
                self._sequence_coordinator.initialize_replay_roster(
                    inventory, valid=not self._external_manifest_failed,
                )
            )
            self._external_manifest_failed = not self._external_roster_valid
        if spool_path is not None:
            # Verify the migration floor on every restart, including legacy
            # or restored shards. Live-only mode read it in the same snapshot
            # as the sequence floor; other spool modes keep their original path.
            # Surviving spool frames are independently scanned before admission.
            progress("SCAN_RECEIVE_IDENTITIES")
            if persisted_receive_floor is None:
                persisted_receive_floor = self.repository.catalog.max_callback_receive_identity()
            minimum_receive_identity_ns = max(time_ns(), persisted_receive_floor)
            progress("OPEN_VALIDATE_SPOOL")
            self._spool_recorder = SharedIndexSpoolRecorder(
                str(spool_path),
                lambda requests: self._commit_admission_batch(requests),
                batch_size=spool_batch_size,
                batch_wait_seconds=spool_batch_wait_seconds,
                max_spool_bytes=spool_max_bytes,
                max_pending_append_requests=spool_append_queue_capacity,
                append_batch_wait_seconds=spool_append_batch_wait_seconds,
                checkpoint_interval_seconds=spool_checkpoint_interval_seconds,
                checkpoint_max_frames=spool_checkpoint_max_frames,
                identity_coordinator=self._sequence_coordinator,
                minimum_receive_identity_ns=minimum_receive_identity_ns,
                segmented_spool=spool_segmented,
                exclusive_append=_spool_exclusive_append,
                segment_bytes=spool_segment_bytes,
                hydrate_record=False,
                _startup_progress=progress,
                wal_checkpoint=self.repository.catalog.checkpoint_live_wal_passive,
                independent_checkpoint=(
                    spool_checkpoint_interval_seconds == SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
                    and spool_checkpoint_max_frames == SharedIndexSpoolRecorder.DEFAULT_CHECKPOINT_MAX_FRAMES
                    and spool_batch_size == SharedIndexSpoolRecorder.DEFAULT_COMMIT_BATCH_SIZE
                    and spool_batch_wait_seconds == SharedIndexSpoolRecorder.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
                ),
            )
        else:
            self._spool_recorder = None

        self._retention_stop = Event()
        # Historical archive/retention is manual-only. A stale service
        # environment must not restart scheduled cloud copy or shard deletion.
        # Live admission, durable consumer cursors and spool remain unchanged.
        self._legacy_retention_requested = os.environ.get("ALGO_JOURNAL_RETENTION", "off") in ("audit", "retire")

    def _claim_write_mode(self, mode: str) -> None:
        # The asynchronous legacy queue and synchronous callback admission
        # have different durability/visibility semantics. Never mix them in
        # one journal instance: a queued lower sequence could otherwise commit
        # after a synchronous higher sequence and fall behind an arrival cursor.
        # Write mode is assigned once under the lock and never reset.
        # Same-mode callers have no state change to serialize. First claims
        # and conflicts still pass through the original atomic check.
        if self._write_mode == mode:
            return
        with self._mode_lock:
            if self._write_mode is None:
                self._write_mode = mode
            elif self._write_mode != mode:
                raise RuntimeError(
                    f"journal write mode is already {self._write_mode}; cannot switch to {mode}"
                )

    def _record_admission_phase(self, phase: str, milliseconds: float) -> None:
        with self._admission_metrics_lock:
            phases = self._admission_metrics["phases"]
            metric = phases.setdefault(
                str(phase), {"count": 0, "total_ms": 0.0, "max_ms": 0.0}
            )
            metric["count"] += 1
            metric["total_ms"] += float(milliseconds)
            metric["max_ms"] = max(metric["max_ms"], float(milliseconds))
        callback = self._external_profile_callback
        if callback is not None:
            try:
                callback(phase, milliseconds)
            except Exception:
                # Profiling must never change durable admission behavior.
                pass

    def _ensure_admission_worker(self) -> None:
        with self._admission_lock:
            if self._closed or self._closing:
                raise RuntimeError("observation journal is closing or closed")
            with self._admission_metrics_lock:
                failed_error = self._admission_failed_error
            if failed_error is not None:
                raise RuntimeError(
                    f"durable admission writer failed: {failed_error}"
                )
            if self._admission_thread is not None and self._admission_thread.is_alive():
                return
            self._admission_stop.clear()
            worker = Thread(
                target=self._run_admission_worker,
                name="shared-index-durable-admission",
                daemon=True,
            )
            self._admission_thread = worker
            try:
                worker.start()
            except Exception:
                self._admission_thread = None
                self._admission_stop.set()
                raise

    def _commit_admission_batch(self, requests: list[dict[str, Any]]) -> tuple[bool, ...]:
        shard_write_seconds: float | None = None

        # Payload serialization and provider-identity extraction are CPU-only.
        # Prepare them before taking the process-shared ordering lock so the
        # critical section contains sequence reservation and durable SQL work.
        prepared = []
        for request in requests:
            record = request["record"]
            if type(record) is dict:
                provider_sequence_number = record.get("provider_sequence_number")
                provider_session_id = record.get("provider_session_id")
                instrument_value = f"{record['exchange']}:{record['segment']}:{record['token']}"
                timestamp_ns = int(record["timestamp_ns"])
                inner_payload = record["payload"]
                if type(inner_payload) is dict and len(inner_payload) > 1:
                    inner_payload = {k: inner_payload[k] for k in sorted(inner_payload)}
                payload = {
                    "ask": record["ask"],
                    "ask_qty": record["ask_qty"],
                    "bid": record["bid"],
                    "bid_qty": record["bid_qty"],
                    "close": record["close"],
                    "exchange": record["exchange"],
                    "exchange_timestamp_ns": record["exchange_timestamp_ns"],
                    "expiry": record["expiry"],
                    "expiry_type": record["expiry_type"],
                    "high": record["high"],
                    "instrument_type": record["instrument_type"],
                    "journal_received_at_ns": request["received_at_ns"],
                    "lot_size": record["lot_size"],
                    "low": record["low"],
                    "ltp": record["ltp"],
                    "oi": record["oi"],
                    "open": record["open"],
                    "option_type": record["option_type"],
                    "payload": inner_payload,
                    "provider_sequence_number": provider_sequence_number,
                    "provider_session_id": provider_session_id,
                    "received_at_monotonic_ns": record["received_at_monotonic_ns"],
                    "received_at_wall_ns": record["received_at_wall_ns"],
                    "segment": record["segment"],
                    "strike": record["strike"],
                    "symbol": record["symbol"],
                    "tick_size": record["tick_size"],
                    "timeframe": record["timeframe"],
                    "timestamp_ns": timestamp_ns,
                    "token": record["token"],
                    "underlying": record["underlying"],
                    "volume": record["volume"],
                }
            else:
                if type(record) is MarketDataRecord:
                    provider_sequence_number = record.provider_sequence_number
                    provider_session_id = record.provider_session_id
                else:
                    provider_sequence_number = getattr(record, "provider_sequence_number", None)
                    provider_session_id = getattr(record, "provider_session_id", None)
                instrument_value = record.instrument.value
                timestamp_ns = record.timestamp_ns
                payload = record.as_dict()
                payload["journal_received_at_ns"] = request["received_at_ns"]
            identity_provider_session_id = (
                provider_session_id if provider_sequence_number is not None else None
            )
            prepared.append((
                instrument_value, timestamp_ns, payload, identity_provider_session_id,
                provider_sequence_number, request.get("receive_identity_ns", request["received_at_ns"]),
                request["received_at_ns"],
            ))

        # Resolve the exact existing IST shard rule once per source timestamp
        # outside the process-shared sequence lock. Reuse it for pre-write
        # inventory checks and post-commit manifest publication. Never cache
        # filesystem identities or proof floors across commits.
        source_days = ()
        shard_paths = {}
        if self._external_replay_enabled and self._write_mode == "spooled":
            day_by_stamp = {}
            days = []
            for _instrument_value, stamp, *_ in prepared:
                if stamp not in day_by_stamp:
                    day_by_stamp[stamp] = _record_date(stamp)
                day = day_by_stamp[stamp]
                days.append(day)
                if day not in shard_paths:
                    shard_paths[day] = shard_path(self._journal_base, day)
            source_days = tuple(days)

        def commit(sequences: tuple[int, ...]) -> tuple[bool, ...]:
            nonlocal shard_write_seconds
            observations = []
            for request, (instrument_value, timestamp_ns, payload, identity_provider_session_id,
                 provider_sequence_number, receive_identity_ns, received_at_ns), sequence in zip(requests, prepared, sequences):
                # Return the exact allocator value with the admission ack. Do
                # not infer it from max_sequence_all(): concurrent instruments
                # may reserve later sequences before this caller wakes.
                request["journal_sequence"] = sequence
                event = HistoricalRecord(
                    source=self.SOURCE,
                    instrument=instrument_value,
                    timeframe=self.TIMEFRAME,
                    timestamp_ns=timestamp_ns,
                    sequence=sequence,
                    payload=payload,
                )
                # Durable receive identity is allocated independently from
                # wall-clock ingestion time and journal arrival ordering.
                observations.append((
                    event, receive_identity_ns, identity_provider_session_id,
                    provider_sequence_number, received_at_ns,
                ))
            write_started = perf_counter()
            try:
                self._register_external_shard_intents(shard_paths)
                results = self._serialized_repository.write_observations_if_identity_absent_batch(
                    observations
                )
                if len(results) != len(requests):
                    raise RuntimeError("journal repository returned an incomplete batch result")
                return results
            finally:
                shard_write_seconds = perf_counter() - write_started

        try:
            results = self._sequence_coordinator.run_serialized_batch(
                source=self.SOURCE,
                timeframe=self.TIMEFRAME,
                count=len(requests),
                operation=commit,
                reservation_block_size=self._sequence_reservation_block,
            )
            # The ordered SQLite transaction has committed and the allocator
            # lock is released. Only newly inserted rows can advance this hint.
            # Never signal on a reservation or a spool-only fsync.
            committed = max(
                (request["journal_sequence"] for request, inserted in zip(requests, results)
                 if inserted),
                default=0,
            )
            if committed:
                self._record_external_commit(requests, source_days, shard_paths, results)
                self._notify_committed(committed)
            return results
        except Exception:
            # A multi-day batch may have committed an earlier shard before a
            # later shard failed. Do not advertise a subsequent higher prefix
            # until a clean owner restart rebuilds all durable shard maxima.
            with self._commit_notification_lock:
                self._external_manifest_failed = True
            raise
        finally:
            # Keep journal metrics and user-supplied profiling callbacks out
            # of the process-shared sequence lock's critical section.
            if shard_write_seconds is not None:
                self._sequence_coordinator._record_profile(
                    "event_shard_write", shard_write_seconds
                )

    def _run_admission_worker(self) -> None:
        while (
            not self._admission_stop.is_set()
            or not self._admission_queue.empty()
            or bool(self._admission_pending)
        ):
            if self._admission_pending:
                first = self._admission_pending.popleft()
            else:
                try:
                    first = self._admission_queue.get(timeout=0.05)
                except Empty:
                    continue
            batch = [first]
            batch_error = None
            try:
                batch_day = _record_date(first["record"].timestamp_ns)
            except Exception as exc:
                batch_day = None
                batch_error = exc
            deadline = monotonic() + self._admission_batch_wait_seconds
            while batch_error is None and len(batch) < self._admission_batch_size:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                try:
                    candidate = self._admission_queue.get(timeout=remaining)
                except Empty:
                    break
                try:
                    candidate_day = _record_date(candidate["record"].timestamp_ns)
                except Exception as exc:
                    self._admission_pending.append(candidate)
                    batch_error = exc
                    break
                if candidate_day != batch_day:
                    # Never split one reserved sequence range across shard
                    # transactions: each acknowledged batch is all-or-nothing.
                    self._admission_pending.append(candidate)
                    break
                batch.append(candidate)

            batch_started_ns = monotonic_ns()
            with self._admission_metrics_lock:
                self._admission_in_flight = len(batch)
            now_ns = batch_started_ns
            queue_waits = [
                max(0, now_ns - request["enqueued_at_monotonic_ns"])
                for request in batch
            ]
            try:
                if batch_error is not None:
                    raise batch_error
                results = self._commit_admission_batch(batch)
                if len(results) != len(batch):
                    raise RuntimeError("durable admission returned an incomplete acknowledgement batch")
                commit_duration_ns = max(0, monotonic_ns() - batch_started_ns)
                with self._admission_metrics_lock:
                    metrics = self._admission_metrics
                    metrics["batches"] += 1
                    metrics["records"] += len(batch)
                    metrics["inserted"] += sum(bool(value) for value in results)
                    metrics["duplicates"] += sum(not bool(value) for value in results)
                    metrics["queue_wait_total_ns"] += sum(queue_waits)
                    metrics["queue_wait_max_ns"] = max(
                        metrics["queue_wait_max_ns"], max(queue_waits, default=0)
                    )
                    metrics["commit_total_ns"] += commit_duration_ns
                    metrics["commit_max_ns"] = max(metrics["commit_max_ns"], commit_duration_ns)
                    metrics["max_batch_size"] = max(metrics["max_batch_size"], len(batch))
                    self._admission_in_flight = 0
                for request, result in zip(batch, results):
                    request["result"] = bool(result)
                    request["done"].set()
            except Exception as exc:
                error_text = f"{type(exc).__name__}: {exc}"[:240]
                # Serialize the failed-state transition with admit()'s
                # check-and-enqueue critical section. Without this lock, a
                # caller can observe writer_failed=False, pause, and enqueue
                # just after this drain has emptied the queue. That request
                # would then wait forever because the worker is exiting.
                # Lock order is admission_lock -> admission_metrics_lock,
                # matching _ensure_admission_worker() and admit().
                with self._admission_lock:
                    with self._admission_metrics_lock:
                        self._admission_failed_error = error_text
                        self._admission_in_flight = 0
                    for request in batch:
                        request["error"] = exc
                        request["done"].set()
                    # Fail closed and release every queued caller; do not
                    # strand callbacks waiting on an acknowledgement.
                    while self._admission_pending:
                        pending = self._admission_pending.popleft()
                        pending["error"] = RuntimeError(
                            f"durable admission writer failed: {error_text}"
                        )
                        pending["done"].set()
                        self._admission_queue.task_done()
                    while True:
                        try:
                            pending = self._admission_queue.get_nowait()
                        except Empty:
                            break
                        pending["error"] = RuntimeError(
                            f"durable admission writer failed: {error_text}"
                        )
                        pending["done"].set()
                        self._admission_queue.task_done()
                    for _request in batch:
                        self._admission_queue.task_done()
                return
            else:
                for _request in batch:
                    self._admission_queue.task_done()

    def start(self) -> None:
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closed")
        if self._spool_recorder is not None:
            self._claim_write_mode("spooled")
            self._spool_recorder.start()
            return
        # The production path is the synchronous admission worker. The legacy
        # queued ingestor starts lazily inside submit(), avoiding an idle
        # second writer thread in the live callback path.
        self._ensure_admission_worker()

    def retry_spool_recorder(self) -> bool:
        """Retry a failed background spool-to-SQLite recorder without losing its log."""
        if self._spool_recorder is None:
            return False
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closing or closed")
        self._claim_write_mode("spooled")
        return self._spool_recorder.retry_after_failure()

    def submit(self, record: Any) -> bool:
        if self._closed:
            raise RuntimeError("observation journal is closed")
        instrument = getattr(record, "instrument", None)
        timestamp_ns = getattr(record, "timestamp_ns", None)
        if instrument is None or not isinstance(timestamp_ns, int) or isinstance(timestamp_ns, bool) or timestamp_ns <= 0:
            raise ValueError("accepted observation requires instrument identity and source timestamp")
        self._claim_write_mode("queued")
        # Broker source timestamps can have millisecond precision, so two
        # distinct accepted updates may legitimately share timestamp_ns.
        # Keep sequence reservation and queue insertion in one critical
        # section so concurrent submitters cannot enqueue out of sequence.
        # The compatibility queue is still single-process only, but it shares
        # the durable allocator so restart/crash gaps can never be reused.
        # The production synchronous admit() path additionally holds the
        # process-shared lock through the event transaction.
        with self._sequence_lock:
            def enqueue(sequence: int) -> bool:
                received_at_ns = time_ns()
                payload = record.as_dict()
                payload["journal_received_at_ns"] = received_at_ns
                event = HistoricalRecord(
                    source=self.SOURCE,
                    instrument=instrument.value,
                    timeframe=self.TIMEFRAME,
                    timestamp_ns=timestamp_ns,
                    sequence=sequence,
                    payload=payload,
                )
                try:
                    return self.ingestor.submit_historical(
                        event, priority=BufferPriority.CRITICAL
                    )
                except TimeoutError:
                    # A full bounded queue must not silently lose an accepted
                    # broker observation. Apply synchronous durable backpressure.
                    try:
                        self._serialized_repository.write_batch(
                            (event,), ingested_at_ns=time_ns()
                        )
                        self._overflow_fallback_writes += 1
                        return True
                    except Exception:
                        self._overflow_fallback_errors += 1
                        raise

            return self._sequence_coordinator.run_serialized(
                source=self.SOURCE,
                timeframe=self.TIMEFRAME,
                operation=enqueue,
            )

    def _validate_admission_record(self, record: Any) -> None:
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closed")
        if type(record) is MarketDataRecord:
            instrument, timestamp_ns = record.instrument, record.timestamp_ns
        else:
            instrument = getattr(record, "instrument", None)
            timestamp_ns = getattr(record, "timestamp_ns", None)
        if instrument is None or not isinstance(timestamp_ns, int) or isinstance(timestamp_ns, bool) or timestamp_ns <= 0:
            raise ValueError("accepted observation requires instrument identity and source timestamp")
        if not (1 <= timestamp_ns <= 253_402_300_799_000_000_000):
            try:
                _record_date(timestamp_ns)
            except (OverflowError, OSError, ValueError) as exc:
                raise ValueError("observation timestamp is outside the supported journal date range") from exc
        if type(record) is MarketDataRecord:
            provider_session_id = record.provider_session_id
            provider_sequence_number = record.provider_sequence_number
        else:
            provider_session_id = getattr(record, "provider_session_id", None)
            provider_sequence_number = getattr(record, "provider_sequence_number", None)
        if provider_sequence_number is not None and (
            isinstance(provider_sequence_number, bool)
            or not isinstance(provider_sequence_number, int)
            or provider_sequence_number <= 0
        ):
            raise ValueError("provider sequence must be a positive integer")
        if provider_sequence_number is not None and provider_session_id is None:
            raise ValueError("provider sequence requires a provider session")
        if provider_session_id is not None and not str(provider_session_id).strip():
            raise ValueError("provider session cannot be blank")
    def admit_spool_batch(self, records: tuple[Any, ...]) -> None:
        """Dedicated IPC admission: validate entire group before durable append."""
        if self._spool_recorder is None:
            raise RuntimeError("spooled admission is required")
        if not 1 <= len(records) <= 64:
            raise ValueError("admission group must contain 1..64 records")
        for record in records:
            self._validate_admission_record(record)
        self._claim_write_mode("spooled")
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closing or closed")
        self._spool_recorder.append_records(records)

    def _admit_coalesced_spool_batches(self, records: tuple[Any, ...]) -> None:
        """Internal child-only coalesced append across already-validated IPC batches."""
        if self._spool_recorder is None:
            raise RuntimeError("spooled admission is required")
        if not 1 <= len(records) <= 256:
            raise ValueError("coalesced admission group must contain 1..256 records")
        for record in records:
            self._validate_admission_record(record)
        self._claim_write_mode("spooled")
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closing or closed")
        self._spool_recorder._append_exclusive(records)

    def _admit_spool_dicts(self, serialized: tuple[dict[str, Any], ...]) -> None:
        """Internal child-only append for parent-validated pre-serialized dicts."""
        if self._spool_recorder is None:
            raise RuntimeError("spooled admission is required")
        if not 1 <= len(serialized) <= 256:
            raise ValueError("serialized admission group must contain 1..256 records")
        self._claim_write_mode("spooled")
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closing or closed")
        self._spool_recorder._append_exclusive((), pre_serialized=serialized)

    def submit_admission(self, record: Any) -> AdmissionTicket:
        """Embedded receipt path; same spool and durability as synchronous admission."""
        return self.submit_batch_admission((record,))

    def submit_batch_admission(self, records: tuple[Any, ...]) -> AdmissionTicket:
        if self._spool_recorder is None:
            raise RuntimeError("spooled admission is required")
        if not 1 <= len(records) <= 64:
            raise ValueError("admission group must contain 1..64 records")
        for record in records:
            self._validate_admission_record(record)
        self._claim_write_mode("spooled")
        if self._closed or self._closing:
            raise RuntimeError("observation journal is closing or closed")
        return self._spool_recorder.submit_records(records)

    def admit_with_sequence(self, record: Any) -> tuple[bool, int | None]:
        """Durably admit one callback and return its exact journal arrival sequence.

        The sequence is available for synchronous SQLite admission. Spool mode
        acknowledges after fsync, before the recorder allocates its SQLite
        sequence, so it deliberately returns None rather than guessing.
        The caller is acknowledged only after the identity and event are durable
        in synchronous mode. Batching amortizes allocator and shard transactions
        without weakening arrival-order replay or fail-closed admission semantics.
        """
        self._validate_admission_record(record)
        if self._spool_recorder is not None:
            self._claim_write_mode("spooled")
            if self._closed or self._closing:
                raise RuntimeError("observation journal is closing or closed")
            # Live-state admission waits only for the bounded fsynced spool.
            # SQLite sequence allocation and shard commits run independently.
            self._spool_recorder.append(record)
            return True, None
        self._claim_write_mode("synchronous")
        self._ensure_admission_worker()
        request = {
            "record": record,
            "received_at_ns": time_ns(),
            "enqueued_at_monotonic_ns": monotonic_ns(),
            "done": Event(),
            "result": None,
            "journal_sequence": None,
            "error": None,
        }
        with self._admission_lock:
            if self._closed or self._closing:
                raise RuntimeError("observation journal is closing or closed")
            with self._admission_metrics_lock:
                failed_error = self._admission_failed_error
            if failed_error is not None:
                raise RuntimeError(
                    f"durable admission writer failed: {failed_error}"
                )
            try:
                self._admission_queue.put(
                    request, timeout=self._admission_put_timeout_seconds
                )
                with self._admission_metrics_lock:
                    self._admission_metrics["queue_high_watermark"] = max(
                        self._admission_metrics["queue_high_watermark"],
                        self._admission_queue.qsize() + len(self._admission_pending) + self._admission_in_flight,
                    )
            except Full as exc:
                with self._admission_metrics_lock:
                    self._admission_metrics["queue_overflows"] += 1
                raise TimeoutError(
                    "durable callback admission queue is full; callback was not accepted"
                ) from exc
        request["done"].wait()
        if request["error"] is not None:
            raise request["error"]
        return bool(request["result"]), request["journal_sequence"]

    def admit(self, record: Any) -> bool:
        """Compatibility boolean admission API used by the live state path."""
        accepted, _sequence = self.admit_with_sequence(record)
        return accepted

    def replay(
        self,
        *,
        instrument: str,
        after_timestamp_ns: int = 0,
        after_sequence: int | None = None,
        through_timestamp_ns: int | None = None,
        limit: int = 1000,
    ) -> tuple[HistoricalRecord, ...]:
        """Read a bounded page after a source-time + arrival-sequence cursor."""
        if self._closed:
            raise RuntimeError("observation journal is closed")
        return self._serialized_repository.read_events(
            instrument=instrument,
            after_timestamp_ns=after_timestamp_ns,
            after_sequence=after_sequence,
            through_timestamp_ns=through_timestamp_ns,
            limit=limit,
        )

    def replay_page(
        self,
        *,
        instrument: str,
        after_timestamp_ns: int = 0,
        after_sequence: int | None = None,
        through_timestamp_ns: int | None = None,
        limit: int = 1000,
    ) -> dict[str, Any]:
        """Return events plus a resumable composite cursor for the next page."""
        events = self.replay(
            instrument=instrument,
            after_timestamp_ns=after_timestamp_ns,
            after_sequence=after_sequence,
            through_timestamp_ns=through_timestamp_ns,
            limit=limit,
        )
        last = events[-1] if events else None
        return {
            "events": events,
            "next_cursor": (
                {"timestamp_ns": last.timestamp_ns, "sequence": last.sequence}
                if last is not None else None
            ),
        }

    def replay_arrivals_page(
        self, *, instrument: str, after_sequence: int = 0, limit: int = 1000,
    ) -> dict[str, Any]:
        """Read observations in durable arrival order, including late source timestamps."""
        if self._closed:
            raise RuntimeError("observation journal is closed")
        if isinstance(after_sequence, bool) or not isinstance(after_sequence, int) or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        events = self._serialized_repository.read_arrivals(
            instrument=instrument, after_sequence=after_sequence, limit=limit,
        )
        last = events[-1] if events else None
        return {
            "events": events,
            "next_cursor": last.sequence if last is not None else None,
        }

    def instruments(self) -> tuple[str, ...]:
        """Return the instruments currently represented in durable journal history."""
        if self._closed:
            raise RuntimeError("observation journal is closed")
        return self._serialized_repository.instruments()

    @staticmethod
    def _validate_consumer_name(name: str) -> str:
        key = str(name).strip()
        if not key or len(key) > 128:
            raise ValueError("consumer name must contain 1 to 128 characters")
        return key

    def _record_checkpoint_operation_locked(
        self, operation: str, lock_wait_ns: int, operation_ns: int, *, failed: bool = False,
    ) -> None:
        metrics = self._consumer_checkpoint_metrics
        metrics[operation] += 1
        metrics["errors"] += int(failed)
        metrics["lock_wait_total_ns"] += lock_wait_ns
        metrics["lock_wait_max_ns"] = max(metrics["lock_wait_max_ns"], lock_wait_ns)
        metrics["operation_total_ns"] += operation_ns
        metrics["operation_max_ns"] = max(metrics["operation_max_ns"], operation_ns)

    def load_consumer_checkpoint(self, name: str) -> int:
        """Load a consumer's last committed global arrival sequence (zero if new)."""
        if self._closed:
            raise RuntimeError("observation journal is closed")
        key = self._validate_consumer_name(name)
        wait_started_ns = monotonic_ns()
        with self._consumer_checkpoint_lock:
            lock_acquired_ns = monotonic_ns()
            try:
                row = self._consumer_checkpoint_db.execute(
                    "SELECT sequence FROM shared_index_consumer_checkpoints WHERE consumer_name=?",
                    (key,),
                ).fetchone()
            except Exception:
                self._record_checkpoint_operation_locked(
                    "loads", lock_acquired_ns - wait_started_ns,
                    monotonic_ns() - lock_acquired_ns, failed=True,
                )
                raise
            self._record_checkpoint_operation_locked(
                "loads", lock_acquired_ns - wait_started_ns,
                monotonic_ns() - lock_acquired_ns,
            )
        return int(row[0]) if row is not None else 0

    def consumer_checkpoints_snapshot(self) -> dict[str, Any]:
        """Expose checkpoint-store health without leaking the database path."""
        if self._closed:
            return {"enabled": False, "closed": True, "consumer_count": 0}
        with self._consumer_checkpoint_lock:
            row = self._consumer_checkpoint_db.execute(
                "SELECT COUNT(*), COALESCE(MAX(sequence), 0) "
                "FROM shared_index_consumer_checkpoints"
            ).fetchone()
            metrics = dict(self._consumer_checkpoint_metrics)
        return {
            "enabled": True,
            "closed": False,
            "consumer_count": int(row[0]),
            "highest_sequence": int(row[1]),
            "durability": "sqlite_wal_full_sync",
            "monotonic": True,
            "metrics": metrics,
        }

    def save_consumer_checkpoint(self, name: str, sequence: int) -> int:
        """Durably advance a consumer checkpoint; never permit cursor regression."""
        if self._closed:
            raise RuntimeError("observation journal is closed")
        key = self._validate_consumer_name(name)
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
            raise ValueError("consumer checkpoint sequence must be a non-negative integer")
        wait_started_ns = monotonic_ns()
        with self._consumer_checkpoint_lock:
            lock_acquired_ns = monotonic_ns()
            try:
                # An equal or older cursor is already durably covered. Use
                # a real database read (not a process-local cache) so another
                # writer's committed checkpoint is visible. No write transaction
                # or timestamp churn is necessary for this idempotent retry.
                row = self._consumer_checkpoint_db.execute(
                    "SELECT sequence FROM shared_index_consumer_checkpoints WHERE consumer_name=?",
                    (key,),
                ).fetchone()
                if row is not None and int(row[0]) >= sequence:
                    self._consumer_checkpoint_metrics["save_noops"] += 1
                else:
                    # Another process may advance after the SELECT. The SQL
                    # predicate, not the Python read, is the monotonic fence.
                    cursor = self._consumer_checkpoint_db.execute(
                        """
                        INSERT INTO shared_index_consumer_checkpoints(consumer_name, sequence, updated_at_ns)
                        VALUES (?, ?, ?)
                        ON CONFLICT(consumer_name) DO UPDATE SET
                            sequence=excluded.sequence,
                            updated_at_ns=excluded.updated_at_ns
                        WHERE excluded.sequence > shared_index_consumer_checkpoints.sequence
                        """,
                        (key, sequence, time_ns()),
                    )
                    changed = bool(cursor.rowcount)
                    self._consumer_checkpoint_db.commit()
                    self._consumer_checkpoint_metrics[
                        "save_writes" if changed else "save_noops"
                    ] += 1
                    row = self._consumer_checkpoint_db.execute(
                        "SELECT sequence FROM shared_index_consumer_checkpoints WHERE consumer_name=?",
                        (key,),
                    ).fetchone()
            except Exception:
                # A failed commit must not leave a pending write transaction
                # for a later read-only retry to mistake for durable state.
                self._consumer_checkpoint_db.rollback()
                self._record_checkpoint_operation_locked(
                    "saves", lock_acquired_ns - wait_started_ns,
                    monotonic_ns() - lock_acquired_ns, failed=True,
                )
                raise
            self._record_checkpoint_operation_locked(
                "saves", lock_acquired_ns - wait_started_ns,
                monotonic_ns() - lock_acquired_ns,
            )
        persisted = int(row[0])
        if persisted < sequence:
            raise RuntimeError("consumer checkpoint regression rejected")
        return persisted

    def register_commit_wakeup(self, wakeup: Event) -> None:
        """Wake a local consumer after ordered journal rows become readable."""
        if not isinstance(wakeup, Event):
            raise TypeError("commit wakeup must be a threading.Event")
        with self._commit_notification_lock:
            self._commit_wakeups.add(wakeup)

    def unregister_commit_wakeup(self, wakeup: Event) -> None:
        with self._commit_notification_lock:
            self._commit_wakeups.discard(wakeup)

    def commit_notification_state(self) -> tuple[int, int]:
        """Generation and maximum locally committed sequence; never a global cursor."""
        with self._commit_notification_lock:
            return self._commit_generation, self._local_committed_sequence

    def _poison_external_roster(self) -> None:
        # Commit the permanent fence BEFORE a write that cannot be represented.
        # If this small metadata write fails the spooled request is retained.
        self._sequence_coordinator.poison_replay_roster()
        with self._commit_notification_lock:
            self._external_roster_valid = False
            self._external_manifest_failed = True

    def _register_external_shard_intents(self, shard_paths) -> None:
        if self._external_roster_storage_fault:
            raise ReplayRosterError("a runtime shard replacement requires owner restart")
        if not self._external_roster_valid or self._write_mode != "spooled":
            return
        # The arrival-sequence advisory lock is already held by the recorder.
        # Known shards need only a stat per distinct day; new days get a single
        # FULL-sync inventory transaction before the first event transaction.
        additions = {}
        for day, shard in shard_paths.items():
            known = self._external_roster.get(shard.name)
            if known is not None:
                try:
                    if roster_identity(shard, known[2]) != known:
                        raise ReplayRosterError("known shard replaced before write")
                except (OSError, ReplayRosterError):
                    self._external_roster_storage_fault = True
                    self._poison_external_roster()
                    raise ReplayRosterError("known shard missing or replaced before write")
                continue
            _, floor, maximum = self.repository.catalog.prepare_shared_replay_shard(day)
            # Only the first activation may bless an existing nonempty
            # inventory. A foreign/late-restored shard is not a new intent.
            if maximum != 0 or floor != 0:
                self._poison_external_roster()
                return
            try:
                additions[shard.name] = roster_identity(shard, floor)
            except (OSError, ReplayRosterError):
                self._poison_external_roster()
                return
        if additions:
            dirfd = os.open(self._journal_base.parent, os.O_DIRECTORY | os.O_RDONLY | os.O_CLOEXEC)
            try:
                os.fsync(dirfd)
            finally:
                os.close(dirfd)
            if not self._sequence_coordinator.register_replay_shards(additions):
                with self._commit_notification_lock:
                    self._external_roster_valid = False
                    self._external_manifest_failed = True
                return
            with self._commit_notification_lock:
                self._external_roster.update(additions)

    def _record_external_commit(self, requests, source_days, shard_paths, results) -> None:
        # Spool batches can span source dates (including delayed observations).
        # Publish only when all contiguous shard runs committed successfully.
        # A metadata error fences external replay, never durable admission.
        if not self._external_replay_enabled or self._write_mode != "spooled" or self._external_manifest_failed:
            return
        try:
            # Aggregate by trading day before constructing filesystem paths.
            # One batch usually contains many observations from the same
            # shard; formatting a Path for every tick wastes feeder CPU.
            maxima = {}
            if len(source_days) != len(requests):
                raise ValueError("missing batch shard routing")
            for request, day, inserted in zip(requests, source_days, results):
                if inserted:
                    maxima[day] = max(maxima.get(day, 0), request["journal_sequence"])
            updates = {}
            for day, sequence in maxima.items():
                shard = shard_paths[day]
                info = shard.stat()
                floor = self.repository.catalog.shared_replay_proof_floor(shard)
                if floor is None or floor >= sequence:
                    raise ValueError("shared replay receipt coverage unavailable")
                updates[shard.name] = (sequence, info.st_dev, info.st_ino, floor)
            with self._commit_notification_lock:
                if len(self._external_committed_shards.keys() | updates.keys()) > 366:
                    # Cap only optional metadata; accept and record every tick.
                    self._external_manifest_failed = True
                    return
                for name, value in updates.items():
                    prior = self._external_committed_shards.get(name)
                    if prior is not None and prior[1:] != value[1:]:
                        self._external_manifest_failed = True
                        return
                    self._external_committed_shards[name] = (
                        max(value[0], prior[0] if prior else 0), *value[1:],
                    )
                    self._external_committed_sequence = max(self._external_committed_sequence, value[0])
        except Exception:
            with self._commit_notification_lock:
                self._external_manifest_failed = True

    def try_external_replay_manifest(self) -> dict | None:
        """Snapshot a committed prefix, never a reservation or spool-only ack.

        Only usable with the exclusive single owner and ordered spool recorder.
        Readers use the exact shard roster corresponding to this prefix.
        """
        if not self._external_replay_enabled or self._write_mode != "spooled" or self._closed or self._closing:
            return None
        if not self._commit_notification_lock.acquire(blocking=False):
            return None
        try:
            if self._external_manifest_failed or len(self._external_committed_shards) > 366:
                return None
            return {
                "stream_id": self._sequence_coordinator.stream_identity,
                "roster_version": ROSTER_VERSION,
                "committed_sequence": self._external_committed_sequence,
                "shards": [
                    {"name": name, "sequence": value[0], "device": value[1], "inode": value[2],
                     "proof_floor": value[3]}
                    for name, value in sorted(self._external_committed_shards.items())
                ],
            }
        finally:
            self._commit_notification_lock.release()

    def _notify_committed(self, sequence: int) -> None:
        # Notification is an optimization, not a second admission transaction.
        # A late or failed listener cannot invalidate an already committed row.
        with self._commit_notification_lock:
            self._commit_generation += 1
            self._local_committed_sequence = max(self._local_committed_sequence, sequence)
            wakeups = tuple(self._commit_wakeups)
        for wakeup in wakeups:
            try:
                wakeup.set()
            except Exception:
                # Replay polling remains the fallback.
                continue

    def latest_reserved_sequence(self) -> int:
        """Return a cheap upper bound for deciding whether durable replay needs a scan.

        The allocator watermark can include a crash gap or an in-flight commit.
        It is therefore used only to skip scans when it is no greater than the
        consumer checkpoint, never to advance a checkpoint or declare rows read.
        """
        return self._sequence_coordinator.latest_reserved_sequence(
            source=self.SOURCE,
            timeframe=self.TIMEFRAME,
        )

    def replay_all_arrivals_page(
        self, *, after_sequence: int = 0, limit: int = 1000,
    ) -> dict[str, Any]:
        """Replay every instrument in one durable arrival-sequence order.

        The sequence is stream-global, so a consumer can checkpoint one cursor
        without maintaining a separate cursor for each option/spot/future.
        """
        if self._closed:
            raise RuntimeError("observation journal is closed")
        events = self._serialized_repository.read_all_arrivals(
            after_sequence=after_sequence, limit=limit,
        )
        last = events[-1] if events else None
        return {
            "events": events,
            "next_cursor": last.sequence if last is not None else None,
        }

    def recorder_snapshot(self) -> dict[str, Any]:
        """Read only recorder state; recovery does not need journal replay or checkpoints."""
        recorder = self._spool_recorder
        if recorder is None:
            return {"enabled": False}
        snap = recorder.snapshot()
        if self._startup_watermark_report is not None:
            snap["startup_checkpoints"] = dict(self._startup_watermark_report)
        return snap

    def snapshot(self, *, include_consumer_checkpoints: bool = True) -> dict[str, Any]:
        # Dedicated recorder IPC samples must not enter a consumer SQLite
        # query or wait on its checkpoint-store lock before returning a durable ACK.
        with self._commit_notification_lock:
            commit_notifications = {
                "generation": self._commit_generation,
                "local_committed_sequence": self._local_committed_sequence,
                "subscriber_count": len(self._commit_wakeups),
            }
            external_replay = {
                "enabled": self._external_replay_enabled,
                "roster_version": ROSTER_VERSION if self._external_replay_enabled else None,
                "roster_valid": self._external_roster_valid,
                "manifest_fenced": self._external_manifest_failed,
                "registered_shards": len(self._external_roster),
                "committed_shards": len(self._external_committed_shards),
                "committed_sequence": self._external_committed_sequence,
                "runtime_storage_fault": self._external_roster_storage_fault,
            }
        with self._admission_metrics_lock:
            admission_metrics = {
                **{key: value for key, value in self._admission_metrics.items() if key != "phases"},
                "phases": {
                    phase: dict(values)
                    for phase, values in self._admission_metrics["phases"].items()
                },
            }
            admission_failed_error = self._admission_failed_error
        admission_metrics.update({
            "queue_depth": self._admission_queue.qsize() + len(self._admission_pending),
            "in_flight_batch_size": self._admission_in_flight,
            "outstanding_depth": self._admission_queue.qsize() + len(self._admission_pending) + self._admission_in_flight,
            "queue_capacity": self._admission_queue.maxsize,
            "batch_size_limit": self._admission_batch_size,
            "batch_wait_seconds": self._admission_batch_wait_seconds,
            "writer_running": bool(
                self._admission_thread is not None and self._admission_thread.is_alive()
            ),
            "writer_failed": admission_failed_error is not None,
            "writer_error": admission_failed_error,
            "durability": {
                "journal_mode": "WAL",
                "synchronous": self.repository.catalog._synchronous,
                "sequence_synchronous": self._sequence_coordinator.synchronous,
                "acknowledgement": (
                    "after_spool_fsync"
                    if self._spool_recorder is not None
                    else "after_identity_event_commit"
                ),
                **(
                    {
                        "sqlite_commit": "background_full_sync_after_spool_ack",
                        "replay_identity": "stable_received_at_ns_plus_provider_session_sequence",
                    }
                    if self._spool_recorder is not None else {}
                ),
            },
        })
        return {
            "enabled": not self._closed and not self._closing,
            "source": self.SOURCE,
            "recorder": self.recorder_snapshot(),
            "timeframe": self.TIMEFRAME,
            "commit_notifications": commit_notifications,
            "external_replay": external_replay,
            "retention_policy": {"scheduled": False, "mode": "MANUAL_ONLY",
                                 "legacy_request_ignored": self._legacy_retention_requested},
            "admission": admission_metrics,
            "writer": self.ingestor.snapshot(),
            "repository": self._serialized_repository.stats(),
            "consumer_checkpoints": (self.consumer_checkpoints_snapshot()
                                     if include_consumer_checkpoints else {
                                         "status": "NOT_SAMPLED_ON_RECORDER_IPC",
                                         "scope": "EXTERNAL_CONSUMERS_OWN_PRIVATE_CHECKPOINTS",
                                     }),
            "overflow_fallback_writes": self._overflow_fallback_writes,
            "overflow_fallback_errors": self._overflow_fallback_errors,
        }

    def close(self, timeout: float = 10.0) -> None:
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("timeout must be a finite positive number")
        # Include contention on the lifecycle lock in the same monotonic
        # budget as worker draining and durable resource closure.
        deadline = monotonic() + float(timeout)
        if not self._close_lock.acquire(timeout=float(timeout)):
            raise TimeoutError("observation journal close lock was not acquired before deadline")
        try:
            if self._closed:
                return

            def remaining(stage: str) -> float:
                budget = deadline - monotonic()
                if budget <= 0:
                    raise TimeoutError(
                        f"observation journal shutdown deadline expired before {stage}"
                    )
                return budget

            self._retention_stop.set()
            with self._admission_lock:
                self._closing = True
                self._admission_stop.set()
                admission_thread = self._admission_thread
            if self._spool_recorder is not None:
                self._spool_recorder.close(timeout=remaining("spool recorder drain"))
            elif admission_thread is not None:
                admission_thread.join(timeout=remaining("durable admission worker drain"))
                if admission_thread.is_alive():
                    raise TimeoutError(
                        "durable admission worker did not drain before shutdown deadline"
                    )
            self.ingestor.close(timeout=remaining("ingestor drain"))
            remaining("arrival sequence ledger close")
            self._sequence_coordinator.close()
            remaining("journal checkpoint")
            self._serialized_repository.checkpoint(mode="PASSIVE", opened_only=True)
            remaining("journal repository close")
            self._serialized_repository.close()
            with self._consumer_checkpoint_lock:
                remaining("consumer checkpoint close")
                self._consumer_checkpoint_db.execute("PRAGMA wal_checkpoint(PASSIVE)")
                self._consumer_checkpoint_db.close()
            with self._admission_lock:
                self._closed = True
                self._closing = False
        finally:
            self._close_lock.release()

