"""Isolated in-process consumer fanout for Shared Runner-owned records.

Each consumer has its own bounded FIFO and worker. A slow or failed consumer
cannot block another consumer's callback path. This adapter never opens or
manages a broker WebSocket and never changes runner subscriptions.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from queue import Empty, Full, Queue
from threading import Event, RLock, Thread, current_thread
from time import monotonic_ns
from typing import Any, Callable, Iterable

from .contracts import InstrumentKey, MarketDataRecord
from .registry import InstrumentDescriptor, InstrumentRegistry


@dataclass
class _ConsumerLane:
    capacity: int
    queue: Queue = field(init=False)
    stop: Event = field(default_factory=Event)
    worker: Thread | None = None
    failed: bool = False
    overflowed: bool = False
    dispatched: int = 0
    errors: int = 0
    rejected: int = 0
    failure_discarded: int = 0
    high_watermark: int = 0
    last_lag_ns: int = 0
    max_lag_ns: int = 0

    def __post_init__(self) -> None:
        self.queue = Queue(maxsize=self.capacity)


class SharedIndexRunnerLocalFeedManager:
    """Per-consumer bounded FIFO fanout attached to a Shared Runner state."""

    def __init__(self, runner: Any, *, queue_capacity: int = 2048) -> None:
        if isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int) or queue_capacity < 1:
            raise ValueError("queue_capacity must be a positive integer")
        state = getattr(runner, "state", None)
        if state is None or not callable(getattr(state, "is_instrument_allowed", None)):
            raise TypeError("runner must expose SharedIndexMarketDataState")
        self.runner = runner
        self.state = state
        self.registry = InstrumentRegistry()
        self._queue_capacity = queue_capacity
        self._lock = RLock()
        self._callbacks: dict[str, Callable[[MarketDataRecord], None]] = {}
        self._subscriptions: dict[str, set[InstrumentKey]] = {}
        self._lanes: dict[str, _ConsumerLane] = {}
        self._original_publish: Callable[[Any], None] | None = None
        self._publish_wrapper: Callable[[Any], None] | None = None
        self._attached = False
        self._closed = False

    def attach(self) -> None:
        with self._lock:
            if self._closed:
                raise RuntimeError("local feed manager is closed")
            if self._attached:
                return
            original = getattr(self.state, "_publish", None)
            if not callable(original):
                raise TypeError("SharedIndexMarketDataState must expose its publish callback")
            self._original_publish = original

            def publish(record: Any) -> None:
                try:
                    original(record)
                finally:
                    self._on_record(record)

            self._publish_wrapper = publish
            self.state._publish = publish
            self._attached = True

    def validate_consumer(self, consumer: str) -> str:
        normalized = str(consumer or "").strip()
        if not normalized:
            raise ValueError("consumer is required")
        return normalized

    def validate_descriptor(self, descriptor: InstrumentDescriptor) -> None:
        underlying = str(getattr(descriptor, "underlying", "") or "").strip().upper()
        kind = str(getattr(descriptor, "instrument_type", "") or "").strip().lower()
        if underlying not in {"NIFTY", "BANKNIFTY"} or kind not in {"index", "option", "future"}:
            raise PermissionError("local feed accepts only Shared Runner NIFTY/BANKNIFTY instruments")
        if not self.state.is_instrument_allowed(descriptor.key):
            raise PermissionError(
                f"instrument {descriptor.key.value} is not currently owned by SharedIndexMarketDataRunner"
            )

    def register_normalized_callback(self, consumer: str, callback: Callable[[MarketDataRecord], None]) -> None:
        name = self.validate_consumer(consumer)
        if not callable(callback):
            raise TypeError("callback must be callable")
        with self._lock:
            if self._closed:
                raise RuntimeError("local feed manager is closed")
            self._callbacks[name] = callback
            self._lanes.setdefault(name, _ConsumerLane(self._queue_capacity))
            self._ensure_worker_locked(name)

    def subscribe(self, consumer: str, keys: Iterable[InstrumentKey], *, mode: int = 3) -> tuple[InstrumentKey, ...]:
        name = self.validate_consumer(consumer)
        normalized = tuple(keys)
        if not normalized:
            raise ValueError("at least one instrument is required")
        if mode not in {1, 2, 3, 4}:
            raise ValueError("mode must be one of 1, 2, 3 or 4")
        for key in normalized:
            if not self.state.is_instrument_allowed(key):
                raise PermissionError(
                    f"instrument {key.value} is not currently owned by SharedIndexMarketDataRunner"
                )
        with self._lock:
            if self._closed:
                raise RuntimeError("local feed manager is closed")
            lane = self._lanes.setdefault(name, _ConsumerLane(self._queue_capacity))
            if lane.failed or lane.overflowed:
                raise RuntimeError(f"consumer lane {name} is degraded; clear and re-register it before reuse")
            self._subscriptions[name] = set(normalized)
            self._ensure_worker_locked(name)
        return normalized

    def _ensure_worker_locked(self, consumer: str) -> None:
        lane = self._lanes[consumer]
        if lane.worker is not None and lane.worker.is_alive():
            return
        lane.stop.clear()
        worker = Thread(
            target=self._dispatch_loop,
            args=(consumer, lane),
            name=f"shared-index-consumer-{consumer[:40]}",
            daemon=True,
        )
        lane.worker = worker
        worker.start()

    def clear_consumer(self, consumer: str) -> None:
        name = str(consumer or "").strip()
        with self._lock:
            self._callbacks.pop(name, None)
            self._subscriptions.pop(name, None)
            lane = self._lanes.pop(name, None)
            if lane is not None:
                lane.stop.set()
        if lane is not None and lane.worker is not None and lane.worker is not current_thread():
            lane.worker.join(timeout=1.0)

    def _on_record(self, record: Any) -> None:
        # Subscriptions are keyed by InstrumentKey, not by its serialized
        # token string. Keep the full exchange/segment/token identity here:
        # broker tokens are not globally unique across segments.
        instrument = getattr(record, "instrument", None)
        if instrument is None:
            return
        with self._lock:
            if self._closed:
                return
            targets = tuple(
                (consumer, lane)
                for consumer, lane in self._lanes.items()
                if instrument in self._subscriptions.get(consumer, set())
                and callable(self._callbacks.get(consumer))
            )
            for consumer, lane in targets:
                if lane.failed or lane.overflowed:
                    lane.rejected += 1
                    continue
                try:
                    lane.queue.put_nowait((record, monotonic_ns()))
                    lane.high_watermark = max(lane.high_watermark, lane.queue.qsize())
                except Full:
                    # Fail closed for this consumer only. Never evict an older
                    # event and then continue as if its stream were contiguous.
                    lane.overflowed = True
                    lane.rejected += 1

    def _dispatch_loop(self, consumer: str, lane: _ConsumerLane) -> None:
        while not lane.stop.is_set() or not lane.queue.empty():
            try:
                record, enqueued_ns = lane.queue.get(timeout=0.05)
            except Empty:
                continue
            try:
                lag_ns = max(0, monotonic_ns() - enqueued_ns)
                lane.last_lag_ns = lag_ns
                lane.max_lag_ns = max(lane.max_lag_ns, lag_ns)
                with self._lock:
                    # A removed/replaced consumer generation must never pick
                    # up callbacks registered by a later generation.
                    is_current = self._lanes.get(consumer) is lane
                    callback = self._callbacks.get(consumer) if is_current else None
                    failed = lane.failed
                if callback is None:
                    continue
                if failed:
                    with self._lock:
                        lane.failure_discarded += 1
                    continue
                try:
                    callback(record)
                    with self._lock:
                        lane.dispatched += 1
                except Exception:
                    with self._lock:
                        lane.errors += 1
                        lane.failed = True
                        lane.stop.set()
            finally:
                lane.queue.task_done()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            consumers = {}
            for name, lane in self._lanes.items():
                status = (
                    "FAILED" if lane.failed else
                    "DEGRADED_OVERFLOW" if lane.overflowed else
                    "RUNNING" if lane.worker is not None and lane.worker.is_alive() else
                    "STOPPED"
                )
                consumers[name] = {
                    "status": status,
                    "queue_depth": lane.queue.qsize(),
                    "queue_capacity": lane.queue.maxsize,
                    "queue_high_watermark": lane.high_watermark,
                    "records_dispatched": lane.dispatched,
                    "callback_errors": lane.errors,
                    "overflow_events": int(lane.overflowed),
                    "rejected_events": lane.rejected,
                    "failure_discarded_events": lane.failure_discarded,
                    "last_lag_ns": lane.last_lag_ns,
                    "max_lag_ns": lane.max_lag_ns,
                }
            return {
                "attached": self._attached,
                "closed": self._closed,
                "consumer_count": len(self._callbacks),
                "subscription_count": sum(len(keys) for keys in self._subscriptions.values()),
                "consumers": consumers,
                "owns_broker_websocket": False,
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            lanes = tuple(self._lanes.values())
            self._callbacks.clear()
            self._subscriptions.clear()
            for lane in lanes:
                lane.stop.set()
            if self._attached and self._publish_wrapper is not None and self._original_publish is not None:
                if getattr(self.state, "_publish", None) is self._publish_wrapper:
                    self.state._publish = self._original_publish
            self._attached = False
        for lane in lanes:
            if lane.worker is not None and lane.worker is not current_thread():
                lane.worker.join(timeout=1.0)
