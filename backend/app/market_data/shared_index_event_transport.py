"""Bounded lane-isolated, per-instrument ordered transport for Shared Runner events.

The transport sits after canonical normalization and before SharedIndexMarketDataState.
It owns no broker sockets or subscriptions. Each market-data lane has independent
partition queues; a stable instrument hash guarantees one FIFO worker per instrument.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, replace
from enum import Enum
from hashlib import blake2b
from math import isfinite
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import monotonic_ns
from typing import Any, Callable

from .contracts import MarketDataRecord
from .provider_sequence_tracker import ProviderSequenceTracker


LANES = ("spot", "options", "futures")
_INSTRUMENT_LANE = {"index": "spot", "option": "options", "future": "futures"}


class TransportAdmission(Enum):
    ACCEPTED = "ACCEPTED"
    EXACT_DUPLICATE_REJECTED = "EXACT_DUPLICATE_REJECTED"
    REJECTED = "REJECTED"


@dataclass(frozen=True)
class MarketDataEvent:
    lane: str
    partition: int
    instrument_key: str
    event_id: str
    provider_session_id: str | None
    provider_sequence_number: int | None
    feed_epoch: str
    record: Any
    enqueued_at_ns: int
    owner_generation: int
    sequence_status: str = "GAP_UNVERIFIABLE"
    sequence_previous: int | None = None
    sequence_current: int | None = None
    epoch_status: str = "UNVERIFIABLE"
    schema_version: int = 1

    def __post_init__(self) -> None:
        if self.schema_version != 1:
            raise ValueError("unsupported market-data event schema version")
        if self.lane not in LANES:
            raise ValueError("market-data event lane is invalid")
        if not isinstance(self.record, MarketDataRecord):
            raise TypeError("market-data event record must be a canonical MarketDataRecord")
        if self.instrument_key != self.record.instrument.value:
            raise ValueError("market-data event instrument identity does not match its record")
        if not self.event_id or self.partition < 0 or self.owner_generation < 0:
            raise ValueError("market-data event identity and generation fields are invalid")


def _feed_epoch(provider_session_id: str | None) -> tuple[str, str, int] | None:
    """Decode manager-issued process/group/generation fencing metadata."""
    if not provider_session_id:
        return None
    parts = str(provider_session_id).split(":")
    if len(parts) < 4:
        return None
    try:
        mode, shard, generation = int(parts[-3]), int(parts[-2]), int(parts[-1])
    except (TypeError, ValueError):
        return None
    if mode < 1 or shard < 0 or generation < 1:
        return None
    return parts[0], f"{mode}:{shard}", generation


def _lane_for(record: Any) -> str | None:
    kind = getattr(getattr(record, "instrument_type", None), "value", None)
    return _INSTRUMENT_LANE.get(str(kind or "").strip().lower())


class SharedIndexEventTransport:
    """Three isolated lanes with bounded stable-hash partitions and FIFO workers.

    Overflow is fail-closed for the affected lane until stop/start. Provider
    sequence gaps are sent to a separate bounded control-plane recovery worker;
    duplicate and out-of-order provider sequences are rejected before dispatch.
    """

    def __init__(
        self,
        handler: Callable[[MarketDataEvent], None],
        *,
        capacity_per_lane: int = 2048,
        partitions_per_lane: int = 4,
        handler_stall_seconds: float = 15.0,
        on_sequence_gap: Callable[..., Any] | None = None,
        on_sequence_observation: Callable[..., Any] | None = None,
    ) -> None:
        if not callable(handler):
            raise TypeError("handler must be callable")
        if isinstance(capacity_per_lane, bool) or not isinstance(capacity_per_lane, int) or capacity_per_lane < 1:
            raise ValueError("capacity_per_lane must be a positive integer")
        if isinstance(partitions_per_lane, bool) or not isinstance(partitions_per_lane, int) or partitions_per_lane < 1:
            raise ValueError("partitions_per_lane must be a positive integer")
        if partitions_per_lane > capacity_per_lane:
            raise ValueError("partitions_per_lane cannot exceed capacity_per_lane")
        if (
            isinstance(handler_stall_seconds, bool)
            or not isinstance(handler_stall_seconds, (int, float))
            or not isfinite(handler_stall_seconds)
            or handler_stall_seconds <= 0
        ):
            raise ValueError("handler_stall_seconds must be finite and positive")
        self._handler_stall_ns = int(handler_stall_seconds * 1_000_000_000)
        self._handler = handler
        self._on_sequence_gap = on_sequence_gap
        self._on_sequence_observation = on_sequence_observation
        self._capacity_per_lane = capacity_per_lane
        self._partitions_per_lane = partitions_per_lane
        # Each partition may borrow unused capacity from its own lane. Queue
        # admission under _lock enforces the aggregate bound; workers only
        # remove entries concurrently. A hot instrument must not fence a lane
        # merely because its fixed hash bucket is full while others are empty.
        self._queues = {
            lane: tuple(Queue(maxsize=capacity_per_lane)
                        for _ in range(partitions_per_lane))
            for lane in LANES
        }
        self._lock = Lock()
        self._running = False
        self._stop = Event()
        self._workers: list[Thread] = []
        self._epochs: dict[tuple[str, str], tuple[str, int]] = {}
        self._overflowed: set[str] = set()
        # A failed state/journal handler is a lane integrity fault. Do not
        # continue publishing later observations as if the missing event had
        # been processed; the application recovery supervisor must restart
        # the runner lifecycle before this lane is admitted again.
        self._handler_failed: set[str] = set()
        self._metrics = {
            lane: {
                "accepted": 0, "processed": 0, "handler_attempts": 0,
                "in_flight": 0, "stale_epoch_rejected": 0,
                "epoch_verified_observations": 0, "epoch_unverifiable_observations": 0,
                "provider_sequence_duplicate_rejected": 0,
                "provider_sequence_exact_duplicate_rejected": 0,
                "provider_sequence_unverified_duplicate_rejected": 0,
                "provider_sequence_out_of_order_rejected": 0,
                "provider_sequence_callback_errors": 0,
                "overflow_events": 0, "overflow_rejected": 0,
                "overflow_discarded": 0, "handler_errors": 0,
                "handler_failure_discarded": 0, "handler_failure_rejected": 0,
                "shutdown_discarded": 0,
                "handler_declined": 0,
                "queue_high_watermark": 0,
                "max_queue_lag_ns": 0, "last_queue_lag_ns": 0,
                "worker_service_total_ns": 0, "worker_service_max_ns": 0,
                "worker_service_last_ns": 0, "worker_service_completed": 0,
            }
            for lane in LANES
        }
        self._last_error: dict[str, str | None] = {lane: None for lane in LANES}
        self._sequence_tracker = ProviderSequenceTracker()
        # Only retain one recently admitted record per instrument. Eviction or
        # missing exchange time means a repeat cannot be verified as exact.
        self._recent_admitted: OrderedDict[str, MarketDataRecord] = OrderedDict()
        self._recent_admitted_limit = max(64, min(2048, capacity_per_lane * len(LANES)))
        self._inflight_started_ns: dict[tuple[str, int], int] = {}

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            if any(worker.is_alive() for worker in self._workers):
                raise RuntimeError("event transport cannot restart while a previous worker is still alive")
            if any(not queue.empty() for lane_queues in self._queues.values() for queue in lane_queues):
                raise RuntimeError("event transport cannot start with retained queued events")
            # A prior stop may have timed out while a handler was still running.
            # Once all old workers and queues are quiescent, this full stop/start
            # boundary is the only point at which lane fault/epoch fences clear.
            self._overflowed.clear()
            self._handler_failed.clear()
            self._epochs.clear()
            self._recent_admitted.clear()
            self._stop.clear()
            for lane in LANES:
                self._last_error[lane] = None
            workers = []
            try:
                for lane in LANES:
                    for partition, queue in enumerate(self._queues[lane]):
                        worker = Thread(
                            target=self._run_partition,
                            args=(lane, partition, queue),
                            name=f"shared-index-events-{lane}-{partition}",
                            daemon=True,
                        )
                        worker.start()
                        workers.append(worker)
            except Exception:
                self._stop.set()
                for worker in workers:
                    worker.join(timeout=1.0)
                self._workers = [worker for worker in workers if worker.is_alive()]
                raise
            self._workers = workers
            self._running = True

    def _partition_for(self, instrument_key: str) -> int:
        digest = blake2b(instrument_key.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % self._partitions_per_lane

    @staticmethod
    def _event_id(
        record: MarketDataRecord,
        instrument_key: str,
        session_id: str | None,
        sequence: int | None,
        receive_fallback_ns: int,
    ) -> str:
        if session_id and sequence is not None:
            return f"{session_id}:{instrument_key}:{sequence}"
        receive_id = (
            getattr(record, "received_at_wall_ns", None)
            or getattr(record, "received_at_monotonic_ns", None)
            or receive_fallback_ns
        )
        return f"{session_id or 'unknown'}:{instrument_key}:receive:{receive_id}"

    def enqueue(self, record: Any, *, owner_generation: int = 0) -> bool:
        """Compatibility boolean: only actually enqueued events are True."""
        return self.enqueue_result(record, owner_generation=owner_generation) is TransportAdmission.ACCEPTED

    def enqueue_result(self, record: Any, *, owner_generation: int = 0) -> TransportAdmission:
        """Distinguish a verified exact duplicate from every other rejection."""
        lane = _lane_for(record)
        instrument = getattr(record, "instrument", None)
        instrument_key = str(getattr(instrument, "value", "") or "")
        if lane is None or not instrument_key:
            return TransportAdmission.REJECTED
        session_id = getattr(record, "provider_session_id", None)
        sequence = getattr(record, "provider_sequence_number", None)
        # Enforce the Angel One protocol contract at the transport boundary too:
        # index packets do not carry a usable provider sequence number.
        if str(getattr(getattr(record, "instrument_type", None), "value", "")).lower() == "index" and sequence is not None:
            try:
                record = replace(record, provider_sequence_number=None)
            except (TypeError, ValueError):
                return TransportAdmission.REJECTED
            sequence = None
        decoded_epoch = _feed_epoch(session_id)
        partition = self._partition_for(instrument_key)
        now_ns = monotonic_ns()
        event = MarketDataEvent(
            lane=lane,
            partition=partition,
            instrument_key=instrument_key,
            event_id=self._event_id(record, instrument_key, session_id, sequence, now_ns),
            provider_session_id=session_id,
            provider_sequence_number=sequence,
            feed_epoch=(f"{decoded_epoch[0]}:{decoded_epoch[1]}:{decoded_epoch[2]}" if decoded_epoch else "unfenced"),
            record=record,
            enqueued_at_ns=now_ns,
            owner_generation=int(owner_generation),
        )
        sequence_status: dict[str, Any] | None = None
        with self._lock:
            if not self._running:
                return TransportAdmission.REJECTED
            if lane in self._overflowed:
                self._metrics[lane]["overflow_rejected"] += 1
                return TransportAdmission.REJECTED
            if lane in self._handler_failed:
                self._metrics[lane]["handler_failure_rejected"] += 1
                return TransportAdmission.REJECTED
            if decoded_epoch is not None:
                process_id, group_id, generation = decoded_epoch
                epoch_key = (lane, group_id)
                current = self._epochs.get(epoch_key)
                if current is not None and current[0] == process_id and generation < current[1]:
                    self._metrics[lane]["stale_epoch_rejected"] += 1
                    return TransportAdmission.REJECTED
                if current is None or current[0] != process_id or generation > current[1]:
                    self._epochs[epoch_key] = (process_id, generation)
            queue = self._queues[lane][partition]
            sequence_status = self._sequence_tracker.observe(instrument_key, session_id, sequence)
            # Carry sequence and epoch verifiability with the accepted event.
            # Recovery notification happens only after state/journal admission.
            event = replace(
                event,
                sequence_status=str(sequence_status.get("status", "GAP_UNVERIFIABLE")),
                sequence_previous=sequence_status.get("previous"),
                sequence_current=sequence_status.get("current"),
                epoch_status="VERIFIED" if decoded_epoch is not None else "UNVERIFIABLE",
            )
            if decoded_epoch is None:
                self._metrics[lane]["epoch_unverifiable_observations"] += 1
            else:
                self._metrics[lane]["epoch_verified_observations"] += 1
            if sequence_status.get("status") == "DUPLICATE":
                self._metrics[lane]["provider_sequence_duplicate_rejected"] += 1
                previous = self._recent_admitted.get(instrument_key)
                if (
                    previous is not None
                    and record.exchange_timestamp_ns is not None
                    and previous.provider_session_id == session_id
                    and previous.provider_sequence_number == sequence
                    and replace(
                        record,
                        received_at_monotonic_ns=previous.received_at_monotonic_ns,
                        received_at_wall_ns=previous.received_at_wall_ns,
                    ) == previous
                ):
                    self._metrics[lane]["provider_sequence_exact_duplicate_rejected"] += 1
                    return TransportAdmission.EXACT_DUPLICATE_REJECTED
                # Same sequence alone is not proof of identical source content.
                self._metrics[lane]["provider_sequence_unverified_duplicate_rejected"] += 1
                return TransportAdmission.REJECTED
            if sequence_status.get("status") == "OUT_OF_ORDER":
                self._metrics[lane]["provider_sequence_out_of_order_rejected"] += 1
                return TransportAdmission.REJECTED
            try:
                if sum(item.qsize() for item in self._queues[lane]) >= self._capacity_per_lane:
                    raise Full
                queue.put_nowait(event)
            except Full:
                self._metrics[lane]["overflow_events"] += 1
                self._overflowed.add(lane)
                self._last_error[lane] = "bounded aggregate event lane queue full; lane fenced until restart"
                return TransportAdmission.REJECTED
            self._metrics[lane]["accepted"] += 1
            if sequence is not None and session_id:
                self._recent_admitted[instrument_key] = record
                self._recent_admitted.move_to_end(instrument_key)
                if len(self._recent_admitted) > self._recent_admitted_limit:
                    self._recent_admitted.popitem(last=False)
            depth = sum(item.qsize() for item in self._queues[lane])
            self._metrics[lane]["queue_high_watermark"] = max(
                self._metrics[lane]["queue_high_watermark"], depth
            )

        # Recovery callbacks are dispatched by the partition worker only after
        # the state/journal handler confirms that this observation was accepted.
        return TransportAdmission.ACCEPTED

    def _is_current_epoch(self, event: MarketDataEvent) -> bool:
        decoded = _feed_epoch(event.provider_session_id)
        if decoded is None:
            return True
        process_id, group_id, generation = decoded
        with self._lock:
            return self._epochs.get((event.lane, group_id)) == (process_id, generation)

    def _run_partition(self, lane: str, partition: int, queue: Queue) -> None:
        while not self._stop.is_set() or not queue.empty():
            try:
                event = queue.get(timeout=0.05)
            except Empty:
                continue
            try:
                with self._lock:
                    overflowed = lane in self._overflowed
                    handler_failed = lane in self._handler_failed
                if overflowed:
                    with self._lock:
                        self._metrics[lane]["overflow_discarded"] += 1
                    continue
                if handler_failed:
                    with self._lock:
                        self._metrics[lane]["handler_failure_discarded"] += 1
                    continue
                if not self._is_current_epoch(event):
                    with self._lock:
                        self._metrics[lane]["stale_epoch_rejected"] += 1
                    continue
                started_ns = monotonic_ns()
                lag_ns = max(0, started_ns - event.enqueued_at_ns)
                with self._lock:
                    self._metrics[lane]["handler_attempts"] += 1
                    self._metrics[lane]["in_flight"] += 1
                    self._inflight_started_ns[(lane, partition)] = started_ns
                    self._metrics[lane]["last_queue_lag_ns"] = lag_ns
                    self._metrics[lane]["max_queue_lag_ns"] = max(
                        self._metrics[lane]["max_queue_lag_ns"], lag_ns
                    )
                try:
                    handler_accepted = self._handler(event)
                except Exception as exc:
                    with self._lock:
                        self._metrics[lane]["handler_errors"] += 1
                        self._handler_failed.add(lane)
                        self._last_error[lane] = (
                            f"{type(exc).__name__}: {exc}; lane fenced pending runner recovery"
                        )[:240]
                else:
                    with self._lock:
                        self._metrics[lane]["processed"] += 1
                        if handler_accepted is False:
                            self._metrics[lane]["handler_declined"] += 1
                    if handler_accepted is not False and event.sequence_status == "GAP" and self._on_sequence_gap is not None:
                        try:
                            self._on_sequence_gap(
                                event.record.instrument,
                                session_id=event.provider_session_id,
                                previous_sequence=event.sequence_previous,
                                current_sequence=event.sequence_current,
                            )
                        except Exception:
                            with self._lock:
                                self._metrics[lane]["provider_sequence_callback_errors"] += 1
                    if handler_accepted is not False and self._on_sequence_observation is not None:
                        try:
                            self._on_sequence_observation(
                                event.record.instrument,
                                event.provider_session_id,
                                event.provider_sequence_number,
                                event.sequence_status,
                                event.record,
                                event.event_id,
                            )
                        except Exception:
                            with self._lock:
                                self._metrics[lane]["provider_sequence_callback_errors"] += 1
                finally:
                    service_ns = max(0, monotonic_ns() - started_ns)
                    with self._lock:
                        self._metrics[lane]["in_flight"] -= 1
                        self._inflight_started_ns.pop((lane, partition), None)
                        metrics = self._metrics[lane]
                        metrics["worker_service_completed"] += 1
                        metrics["worker_service_last_ns"] = service_ns
                        metrics["worker_service_total_ns"] += service_ns
                        metrics["worker_service_max_ns"] = max(
                            metrics["worker_service_max_ns"], service_ns
                        )
            finally:
                queue.task_done()

    def stop(self, *, timeout: float = 5.0, drain: bool = True) -> bool:
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        with self._lock:
            if not self._running and not self._workers:
                return True
            self._running = False
            workers = tuple(self._workers)
        if not drain:
            self._stop.set()
            for lane_queues in self._queues.values():
                for queue in lane_queues:
                    while True:
                        try:
                            queue.get_nowait()
                        except Empty:
                            break
                        else:
                            queue.task_done()
                            with self._lock:
                                lane = next(
                                    name for name, lane_queues in self._queues.items()
                                    if queue in lane_queues
                                )
                                self._metrics[lane]["shutdown_discarded"] += 1
        else:
            deadline = monotonic_ns() + int(timeout * 1_000_000_000)
            while any(not queue.empty() for lane_queues in self._queues.values() for queue in lane_queues):
                if monotonic_ns() >= deadline:
                    self._stop.set()
                    break
                # Workers are independent; this short sleep is only a shutdown drain wait.
                Event().wait(0.005)
            self._stop.set()
        deadline = monotonic_ns() + int(timeout * 1_000_000_000)
        for worker in workers:
            worker.join(timeout=max(0.0, (deadline - monotonic_ns()) / 1_000_000_000))
        workers_stopped = not any(worker.is_alive() for worker in workers)
        if workers_stopped:
            # An unexpectedly exited partition may leave queued events behind.
            # Once every worker is gone, account for and discard that unresolved
            # backlog explicitly rather than reporting a false clean drain.
            for lane, lane_queues in self._queues.items():
                for queue in lane_queues:
                    while True:
                        try:
                            queue.get_nowait()
                        except Empty:
                            break
                        else:
                            queue.task_done()
                            with self._lock:
                                self._metrics[lane]["shutdown_discarded"] += 1
        with self._lock:
            self._workers = [worker for worker in workers if worker.is_alive()]
            queues_empty = not any(
                not queue.empty()
                for lane_queues in self._queues.values()
                for queue in lane_queues
            )
            in_flight = sum(self._metrics[lane]["in_flight"] for lane in LANES)
            drained = workers_stopped and queues_empty and in_flight == 0
            if drained:
                self._overflowed.clear()
                self._handler_failed.clear()
                self._epochs.clear()
        return drained

    def snapshot(self) -> dict[str, Any]:
        now_ns = monotonic_ns()
        with self._lock:
            result = {}
            for lane in LANES:
                metrics = dict(self._metrics[lane])
                depth = sum(queue.qsize() for queue in self._queues[lane])
                live_workers = sum(
                    1 for worker in self._workers
                    if worker.is_alive() and f"-{lane}-" in worker.name
                )
                oldest_inflight = max((
                    max(0, now_ns - started) for (active_lane, _), started
                    in self._inflight_started_ns.items() if active_lane == lane
                ), default=0)
                if not self._running:
                    status = "STOPPED"
                elif lane in self._overflowed:
                    status = "DEGRADED_OVERFLOW"
                elif lane in self._handler_failed:
                    status = "DEGRADED_HANDLER"
                elif live_workers != self._partitions_per_lane:
                    status = "DEGRADED_WORKER_EXIT"
                elif oldest_inflight >= self._handler_stall_ns:
                    # Operational progress, NOT exchange tick freshness. A
                    # blocked worker is degraded even when the thread is alive.
                    status = "DEGRADED_HANDLER_STALL"
                else:
                    status = "RUNNING"
                metrics.update({
                    "status": status,
                    "queue_depth": depth,
                    "queue_capacity": self._capacity_per_lane,
                    "partition_queue_depths": [queue.qsize() for queue in self._queues[lane]],
                    "capacity_policy": "SHARED_LANE_BUDGET",
                    "partitions": self._partitions_per_lane,
                    "workers": live_workers,
                    "oldest_queued_age_ns": 0,
                    "oldest_in_flight_age_ns": oldest_inflight,
                    "handler_stall_threshold_ns": self._handler_stall_ns,
                    "last_error": self._last_error[lane],
                })
                if depth:
                    ages = []
                    for queue in self._queues[lane]:
                        with queue.mutex:
                            # FIFO order makes the head the oldest queued item.
                            # Avoid a full queue scan under the ingress lock.
                            if queue.queue:
                                ages.append(max(0, now_ns - queue.queue[0].enqueued_at_ns))
                    metrics["oldest_queued_age_ns"] = max(ages, default=0)
                result[lane] = metrics
            return {
                "enabled": self._running,
                "capacity_per_lane": self._capacity_per_lane,
                "partitions_per_lane": self._partitions_per_lane,
                "total_worker_count": sum(1 for worker in self._workers if worker.is_alive()),
                "provider_sequence_integrity": self._sequence_tracker.snapshot(),
                "lanes": result,
            }


__all__ = ["MarketDataEvent", "SharedIndexEventTransport", "TransportAdmission"]
