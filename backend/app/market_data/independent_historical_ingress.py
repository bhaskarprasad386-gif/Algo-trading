"""Independent, bounded, lossless historical recorder ingress.

Decouples the live market-data dispatch path from historical durable ACK,
spool fsync, SQLite commits, and recorder process restarts.

Durability boundary & failure model:
- In-memory FIFO buffer (default 8,192 records) absorbs microbursts without
  blocking live transport workers or scanner consumers.
- If the in-memory buffer reaches capacity (e.g., prolonged recorder stall,
  process crash/restart, or disk slowdown), overflow records are spilled
  losslessly in strict FIFO order to a bounded disk overflow spool
  (SharedIndexDurableSpool) rather than dropping, overwriting, or coalescing.
- Once the recorder drains or recovers, overflow-spooled records are replayed
  in strict FIFO order ahead of any newer in-memory records.
- If disk itself is exhausted (SpoolFullError / OSError) or the recorder is
  permanently fenced, the historical path fails closed (recording
  overflow_rejected and last_error) while NEVER blocking or crashing live
  scanner dispatch.
- Unflushed in-memory records not yet spilled or fsynced to the spool are
  bounded by the in-memory buffer window (~seconds) and are only at risk on
  an abrupt SIGKILL/power loss of the feed-owner process itself.
"""
from __future__ import annotations

from collections import deque
from pathlib import Path
from threading import Condition, Lock, Thread
from time import monotonic, sleep
from typing import Any, Callable

from .contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from .shared_index_admission_continuation import AdmissionTicket
from .shared_index_durable_spool import SharedIndexDurableSpool, SpoolFullError
from .shared_index_spool_recorder import SpoolBackpressureError, SpoolRecorderError


def _serialize_overflow_record(record: MarketDataRecord) -> dict[str, Any]:
    return {"record": record.as_dict()}


def _deserialize_overflow_record(payload: dict[str, Any]) -> MarketDataRecord:
    data = payload.get("record")
    if not isinstance(data, dict):
        raise ValueError("overflow spool frame missing canonical record")
    instrument = InstrumentKey(
        str(data["exchange"]), str(data["segment"]), str(data["token"])
    )
    kind = InstrumentType(str(data["instrument_type"]))
    raw_option = data.get("option_type")
    option = OptionType(str(raw_option)) if raw_option else None
    return MarketDataRecord(
        instrument=instrument,
        symbol=str(data["symbol"]),
        instrument_type=kind,
        timestamp_ns=data["timestamp_ns"],
        exchange_timestamp_ns=data.get("exchange_timestamp_ns"),
        received_at_monotonic_ns=data.get("received_at_monotonic_ns"),
        provider_sequence_number=data.get("provider_sequence_number"),
        provider_session_id=data.get("provider_session_id"),
        timeframe=str(data.get("timeframe") or "1s"),
        ltp=data.get("ltp"),
        bid=data.get("bid"),
        ask=data.get("ask"),
        bid_qty=data.get("bid_qty"),
        ask_qty=data.get("ask_qty"),
        volume=data.get("volume"),
        oi=data.get("oi"),
        open=data.get("open"),
        high=data.get("high"),
        low=data.get("low"),
        close=data.get("close"),
        underlying=data.get("underlying"),
        expiry=data.get("expiry"),
        expiry_type=data.get("expiry_type"),
        strike=data.get("strike"),
        option_type=option,
        lot_size=data.get("lot_size"),
        tick_size=data.get("tick_size"),
        payload=data.get("payload") or {},
        received_at_wall_ns=data.get("received_at_wall_ns"),
    )


class IndependentHistoricalIngress:
    """Non-blocking, lossless, FIFO-preserving historical recorder feeder."""

    DEFAULT_MEMORY_CAPACITY = 8192
    DEFAULT_MAX_BATCH = 64
    DEFAULT_BATCH_WAIT_SECONDS = 0.015
    DEFAULT_MAX_INFLIGHT_BATCHES = 16
    DEFAULT_OVERFLOW_MAX_BYTES = 256 * 1024 * 1024

    def __init__(
        self,
        *,
        submit_batch_admission: Callable[[tuple[Any, ...]], AdmissionTicket] | None = None,
        submit_admission: Callable[[Any], AdmissionTicket] | None = None,
        admit: Callable[[Any], Any] | None = None,
        overflow_spool_path: str | None = None,
        memory_capacity: int = DEFAULT_MEMORY_CAPACITY,
        max_batch: int = DEFAULT_MAX_BATCH,
        batch_wait_seconds: float = DEFAULT_BATCH_WAIT_SECONDS,
        max_inflight_batches: int = DEFAULT_MAX_INFLIGHT_BATCHES,
        overflow_max_bytes: int = DEFAULT_OVERFLOW_MAX_BYTES,
    ) -> None:
        if submit_batch_admission is None and submit_admission is None and admit is None:
            raise ValueError("IndependentHistoricalIngress requires at least one historical sink")
        if memory_capacity < 1:
            raise ValueError("memory_capacity must be positive")
        if not 1 <= max_batch <= 64:
            raise ValueError("max_batch must be between 1 and 64")
        self._submit_batch = submit_batch_admission
        self._submit_single = submit_admission
        self._admit = admit
        self._memory_capacity = int(memory_capacity)
        self._max_batch = int(max_batch)
        self._batch_wait_seconds = float(batch_wait_seconds)
        self._max_inflight_batches = int(max_inflight_batches)
        self._overflow_spool_path = overflow_spool_path
        self._overflow_max_bytes = int(overflow_max_bytes)

        self._lock = Lock()
        self._condition = Condition(self._lock)
        self._queue: deque[Any] = deque()
        self._inflight_tickets: deque[tuple[AdmissionTicket, int]] = deque()
        self._submitting = False
        self._overflow_spool: SharedIndexDurableSpool | None = None
        self._overflow_read_offset = 0
        self._overflow_pending_count = 0

        self._running = False
        self._stopping = False
        self._worker: Thread | None = None
        self._failed = False
        self._last_error: str | None = None

        self._metrics = {
            "enqueued": 0,
            "admitted": 0,
            "acked": 0,
            "rejected": 0,
            "overflow_spilled": 0,
            "overflow_replayed": 0,
            "overflow_rejected": 0,
            "batches": 0,
            "max_batch_size": 0,
            "queue_highwater": 0,
            "backpressure_waits": 0,
            "sink_errors": 0,
        }

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            self._stopping = False
            self._failed = False
            self._last_error = None
            if self._overflow_spool_path and self._overflow_spool is None:
                self._overflow_spool = SharedIndexDurableSpool(
                    self._overflow_spool_path,
                    max_bytes=self._overflow_max_bytes,
                )
                self._overflow_read_offset = 0
                self._overflow_pending_count = sum(
                    1 for _ in self._overflow_spool.replay_with_offsets(after_offset=0)
                )
            self._running = True
            self._worker = Thread(
                target=self._run,
                name="shared-index-historical-ingress",
                daemon=True,
            )
            self._worker.start()

    def stop(self, *, timeout: float = 15.0) -> bool:
        with self._lock:
            if not self._running:
                return True
            self._stopping = True
            self._condition.notify_all()
            worker = self._worker
        if worker is not None:
            worker.join(timeout=timeout)
        with self._lock:
            drained = worker is None or not worker.is_alive()
            if drained:
                self._running = False
                self._worker = None
                if self._overflow_spool is not None:
                    try:
                        self._overflow_spool.close()
                    finally:
                        self._overflow_spool = None
            return drained

    def enqueue(self, record: Any) -> bool:
        """Non-blocking lossless enqueue for a single live-accepted record."""
        return self.enqueue_batch((record,))

    def enqueue_batch(self, records: tuple[Any, ...] | list[Any]) -> bool:
        """Non-blocking lossless enqueue for a batch of live-accepted records."""
        if not records:
            return True
        count = len(records)
        spill_needed: list[Any] | None = None
        with self._lock:
            if not self._running or self._stopping:
                self._metrics["rejected"] += count
                return False
            self._metrics["enqueued"] += count
            # If overflow spool already has pending records, spill new arrivals
            # to the overflow spool too so strict FIFO order is preserved.
            if self._overflow_pending_count > 0 or len(self._queue) + count > self._memory_capacity:
                if self._overflow_spool is None:
                    self._metrics["overflow_rejected"] += count
                    self._metrics["rejected"] += count
                    self._failed = True
                    self._last_error = "historical ingress memory buffer full without overflow spool"
                    return False
                spill_needed = list(records)
            else:
                was_empty = not self._queue
                self._queue.extend(records)
                self._metrics["queue_highwater"] = max(
                    self._metrics["queue_highwater"], len(self._queue)
                )
                if was_empty or len(self._queue) >= self._max_batch:
                    self._condition.notify_all()
                return True

        # Spill outside the main lock only for serialization; spool has its own lock.
        try:
            payloads = [_serialize_overflow_record(r) for r in spill_needed]
            self._overflow_spool.append_many(payloads)
        except (SpoolFullError, OSError, Exception) as exc:
            with self._lock:
                self._metrics["overflow_rejected"] += count
                self._metrics["rejected"] += count
                self._failed = True
                self._last_error = f"historical overflow spool failed: {type(exc).__name__}: {exc}"[:300]
            return False
        with self._lock:
            self._overflow_pending_count += count
            self._metrics["overflow_spilled"] += count
            self._condition.notify_all()
        return True

    def flush(self, *, timeout: float = 15.0) -> bool:
        """Wait until all currently enqueued records are submitted and ACKed."""
        deadline = monotonic() + timeout
        with self._lock:
            while monotonic() < deadline:
                self._reap_settled_tickets_locked()
                if (
                    not self._queue
                    and not self._submitting
                    and self._overflow_pending_count == 0
                    and not self._inflight_tickets
                ):
                    return True
                if self._failed and not self._queue and not self._submitting and not self._inflight_tickets:
                    return False
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(min(0.05, remaining))
            self._reap_settled_tickets_locked()
            return (
                not self._queue
                and not self._submitting
                and self._overflow_pending_count == 0
                and not self._inflight_tickets
            )

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            self._reap_settled_tickets_locked()
            return {
                **self._metrics,
                "running": self._running,
                "failed": self._failed,
                "last_error": self._last_error,
                "queue_depth": len(self._queue),
                "queue_capacity": self._memory_capacity,
                "inflight_batches": len(self._inflight_tickets),
                "overflow_pending": self._overflow_pending_count,
            }

    def _reap_settled_tickets_locked(self) -> None:
        while self._inflight_tickets and self._inflight_tickets[0][0].done():
            ticket, count = self._inflight_tickets.popleft()
            try:
                ticket.result(timeout=0)
                self._metrics["acked"] += count
            except Exception as exc:
                self._metrics["sink_errors"] += 1
                self._metrics["rejected"] += count
                self._failed = True
                self._last_error = f"{type(exc).__name__}: {exc}"[:300]

    def _drain_batch_locked(self) -> tuple[list[Any], int | None]:
        """Claim up to _max_batch records, prioritizing overflow spool for FIFO."""
        if self._overflow_pending_count > 0 and self._overflow_spool is not None:
            frames = []
            iterator = self._overflow_spool.replay_with_offsets(after_offset=self._overflow_read_offset)
            try:
                for start_off, end_off, payload in iterator:
                    frames.append((end_off, _deserialize_overflow_record(payload)))
                    if len(frames) >= self._max_batch:
                        break
            finally:
                iterator.close()
            if frames:
                next_offset = frames[-1][0]
                return [rec for _, rec in frames], next_offset
        batch = []
        while self._queue and len(batch) < self._max_batch:
            batch.append(self._queue.popleft())
        return batch, None

    def _run(self) -> None:
        while True:
            with self._lock:
                self._reap_settled_tickets_locked()
                while (
                    not self._queue
                    and self._overflow_pending_count == 0
                    and not self._stopping
                ):
                    self._condition.wait(timeout=0.05)
                    self._reap_settled_tickets_locked()
                if self._stopping and not self._queue and self._overflow_pending_count == 0:
                    # Wait for remaining in-flight tickets to settle
                    while self._inflight_tickets:
                        ticket, count = self._inflight_tickets[0]
                        self._lock.release()
                        try:
                            ticket.result(timeout=5.0)
                        except Exception:
                            pass
                        finally:
                            self._lock.acquire()
                        self._reap_settled_tickets_locked()
                    self._condition.notify_all()
                    return

                # Small bounded collection window when queue is small and not stopping
                if (
                    self._overflow_pending_count == 0
                    and 0 < len(self._queue) < 16
                    and not self._stopping
                    and self._batch_wait_seconds > 0
                ):
                    self._condition.wait(timeout=self._batch_wait_seconds)

                # Bound in-flight batches to avoid saturating recorder IPC capacity
                while (
                    len(self._inflight_tickets) >= self._max_inflight_batches
                    and not self._stopping
                ):
                    self._reap_settled_tickets_locked()
                    if len(self._inflight_tickets) < self._max_inflight_batches:
                        break
                    ticket = self._inflight_tickets[0][0]
                    self._lock.release()
                    try:
                        ticket.result(timeout=0.05)
                    except Exception:
                        pass
                    finally:
                        self._lock.acquire()
                    self._reap_settled_tickets_locked()

                batch, overflow_next_offset = self._drain_batch_locked()
                if batch:
                    self._submitting = True

            if not batch:
                continue

            batch_tuple = tuple(batch)
            count = len(batch_tuple)
            submitted_ticket: AdmissionTicket | None = None
            while True:
                try:
                    if self._submit_batch is not None:
                        submitted_ticket = self._submit_batch(batch_tuple)
                    elif self._submit_single is not None:
                        # Fallback for single-record continuation sinks
                        for rec in batch_tuple:
                            submitted_ticket = self._submit_single(rec)
                            with self._lock:
                                self._inflight_tickets.append((submitted_ticket, 1))
                        submitted_ticket = None
                    else:
                        for rec in batch_tuple:
                            self._admit(rec)
                        with self._lock:
                            self._metrics["acked"] += count
                    break
                except SpoolBackpressureError:
                    with self._lock:
                        self._metrics["backpressure_waits"] += 1
                    sleep(0.005)
                    if self._stopping:
                        break
                except Exception as exc:
                    with self._lock:
                        self._metrics["sink_errors"] += 1
                        self._metrics["rejected"] += count
                        self._failed = True
                        self._last_error = f"{type(exc).__name__}: {exc}"[:300]
                        self._condition.notify_all()
                    break

            with self._lock:
                self._submitting = False
                self._metrics["admitted"] += count
                self._metrics["batches"] += 1
                self._metrics["max_batch_size"] = max(self._metrics["max_batch_size"], count)
                if submitted_ticket is not None:
                    self._inflight_tickets.append((submitted_ticket, count))
                if overflow_next_offset is not None:
                    self._overflow_read_offset = overflow_next_offset
                    self._overflow_pending_count = max(0, self._overflow_pending_count - count)
                    self._metrics["overflow_replayed"] += count
                    if self._overflow_pending_count == 0 and self._overflow_spool is not None:
                        # Compact overflow spool once fully drained
                        try:
                            self._overflow_spool.compact_prefix(self._overflow_read_offset)
                            self._overflow_read_offset = 0
                        except Exception:
                            pass
                self._reap_settled_tickets_locked()
                self._condition.notify_all()
