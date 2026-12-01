"""Durable append-only journal for accepted Shared Index Runner observations."""

from __future__ import annotations

from threading import Lock
from time import perf_counter, time_ns
from typing import Any, Iterable

from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.bounded_buffer import BufferPriority
from app.market_data.ingestion import BoundedMarketDataIngestor
from app.market_data.persistence import DailySQLiteMarketDataRepository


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

    def checkpoint(self, *, mode: str = "PASSIVE"):
        with self._lock:
            return self.repository.checkpoint(mode=mode)

    def stats(self):
        with self._lock:
            return self.repository.stats()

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
        with self._lock:
            iterator = self.repository.catalog.iter_records(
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

    def max_sequence(self, *, instrument: str) -> int:
        with self._lock:
            return self.repository.catalog.max_sequence(
                source=SharedIndexObservationJournal.SOURCE,
                instrument=instrument,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
            )

    def max_sequence_all(self) -> int:
        with self._lock:
            return self.repository.catalog.max_sequence_for_stream(
                source=SharedIndexObservationJournal.SOURCE,
                timeframe=SharedIndexObservationJournal.TIMEFRAME,
            )

    def read_arrivals(self, *, instrument: str, after_sequence: int = 0, limit: int = 1000) -> tuple[HistoricalRecord, ...]:
        if not instrument.strip():
            raise ValueError("instrument is required")
        with self._lock:
            return tuple(self.repository.catalog.iter_records_by_sequence(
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
    ) -> None:
        if not str(path).strip():
            raise ValueError("journal path is required")
        self.repository = DailySQLiteMarketDataRepository(str(path))
        self._serialized_repository = _SerializedJournalRepository(self.repository)
        self.ingestor = BoundedMarketDataIngestor(
            self._serialized_repository,
            max_queue=queue_capacity,
            batch_size=batch_size,
            flush_seconds=flush_seconds,
            put_timeout_seconds=put_timeout_seconds,
            record_source=self.SOURCE,
        )
        self._closed = False
        self._overflow_fallback_writes = 0
        self._overflow_fallback_errors = 0
        self._sequence_lock = Lock()
        self._mode_lock = Lock()
        self._write_mode: str | None = None
        self._sequence_coordinator = SQLiteArrivalSequenceCoordinator(
            path, profile_callback=profile_callback
        )
        self._sequence_coordinator.ensure_at_least(
            source=self.SOURCE,
            timeframe=self.TIMEFRAME,
            minimum=self._serialized_repository.max_sequence_all(),
        )

    def _claim_write_mode(self, mode: str) -> None:
        # The asynchronous legacy queue and synchronous callback admission
        # have different durability/visibility semantics. Never mix them in
        # one journal instance: a queued lower sequence could otherwise commit
        # after a synchronous higher sequence and fall behind an arrival cursor.
        with self._mode_lock:
            if self._write_mode is None:
                self._write_mode = mode
            elif self._write_mode != mode:
                raise RuntimeError(
                    f"journal write mode is already {self._write_mode}; cannot switch to {mode}"
                )

    def start(self) -> None:
        if self._closed:
            raise RuntimeError("observation journal is closed")
        self.ingestor.start()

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

    def admit(self, record: Any) -> bool:
        """Synchronously commit callback identity before downstream state publication.

        Provider sequence is authoritative only when both sequence and socket
        session are present. Feeds without provider sequence use a unique local
        receive identity and are not falsely deduplicated by timestamp.
        """
        if self._closed:
            raise RuntimeError("observation journal is closed")
        instrument = getattr(record, "instrument", None)
        timestamp_ns = getattr(record, "timestamp_ns", None)
        if instrument is None or not isinstance(timestamp_ns, int) or isinstance(timestamp_ns, bool) or timestamp_ns <= 0:
            raise ValueError("accepted observation requires instrument identity and source timestamp")
        provider_session_id = getattr(record, "provider_session_id", None)
        provider_sequence_number = getattr(record, "provider_sequence_number", None)
        if provider_sequence_number is not None and provider_session_id is None:
            raise ValueError("provider sequence requires a provider session")
        if provider_session_id is not None and not str(provider_session_id).strip():
            raise ValueError("provider session cannot be blank")
        # Some feeds (notably Angel One index packets) identify the socket
        # session but do not expose a provider sequence. Keep the session in
        # the event payload for diagnostics, but use the unique local receive
        # identity for persistence. Provider deduplication is valid only when
        # both pieces of provider identity are present.
        identity_provider_session_id = (
            provider_session_id if provider_sequence_number is not None else None
        )
        self._claim_write_mode("synchronous")
        # Sequence allocation and durable commit must be one serialized
        # operation. Otherwise callback A can reserve sequence N, callback B
        # commit N+1, a replay reader advance past N+1, and A commit N later;
        # that late commit would then be invisible behind the replay cursor.
        with self._sequence_lock:
            def commit(sequence: int) -> bool:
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
                # receive_identity_ns remains a collision-safe fallback for feeds that
                # do not expose provider sequence (notably index/depth packets).
                event_write_started = perf_counter()
                try:
                    return self._serialized_repository.write_observation_if_identity_absent(
                        event,
                        receive_identity_ns=sequence,
                        provider_session_id=identity_provider_session_id,
                        provider_sequence_number=provider_sequence_number,
                        ingested_at_ns=received_at_ns,
                    )
                finally:
                    self._sequence_coordinator._record_profile(
                        "event_shard_write", perf_counter() - event_write_started
                    )

            # The file lock spans reservation and the shard transaction. SQLite
            # serializes allocator updates across processes; the advisory lock
            # prevents process B from committing sequence N+1 before process A
            # has committed sequence N. A crash after reservation may leave a
            # harmless gap, never a reused sequence.
            return self._sequence_coordinator.run_serialized(
                source=self.SOURCE,
                timeframe=self.TIMEFRAME,
                operation=commit,
            )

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

    def snapshot(self) -> dict[str, Any]:
        return {
            "enabled": not self._closed,
            "source": self.SOURCE,
            "timeframe": self.TIMEFRAME,
            "writer": self.ingestor.snapshot(),
            "repository": self._serialized_repository.stats(),
            "overflow_fallback_writes": self._overflow_fallback_writes,
            "overflow_fallback_errors": self._overflow_fallback_errors,
        }

    def close(self, timeout: float = 10.0) -> None:
        if self._closed:
            return
        self.ingestor.close(timeout=timeout)
        self._serialized_repository.checkpoint(mode="PASSIVE")
        self._serialized_repository.close()
        self._closed = True
