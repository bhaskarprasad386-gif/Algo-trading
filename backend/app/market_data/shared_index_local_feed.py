"""In-process fanout for records already owned by SharedIndexMarketDataRunner.

This adapter never opens or manages a broker WebSocket. Each local consumer has
its own bounded queue and dispatch worker so one slow scanner cannot cause
another scanner's market-data events to be dropped.
"""
from __future__ import annotations

from queue import Empty, Full, Queue
from threading import Event, RLock, Thread, current_thread
from time import monotonic_ns
from typing import Any, Callable, Iterable

from .contracts import InstrumentKey, MarketDataRecord
from .registry import InstrumentDescriptor, InstrumentRegistry


# Serialize attach/close ownership transitions across managers sharing one state.
_ATTACH_LOCK = RLock()
_OWNER_ATTR = "_shared_index_local_feed_manager_owner"


class SharedIndexRunnerLocalFeedManager:
    """Bounded, consumer-isolated fanout over the Shared Runner's accepted ticks."""

    def __init__(self, runner: Any, *, queue_capacity: int = 2048) -> None:
        if isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int) or queue_capacity < 1:
            raise ValueError("queue_capacity must be a positive integer")
        state = getattr(runner, "state", None)
        if state is None or not callable(getattr(state, "is_instrument_allowed", None)):
            raise TypeError("runner must expose SharedIndexMarketDataState")
        self.runner = runner
        self.state = state
        self.registry = InstrumentRegistry()
        self.queue_capacity = queue_capacity
        self._lock = RLock()
        self._callbacks: dict[str, Callable[[MarketDataRecord], None]] = {}
        self._subscriptions: dict[str, set[str]] = {}
        self._queues: dict[str, Queue[tuple[MarketDataRecord, int, int, int | None, int]]] = {}
        self._stops: dict[str, Event] = {}
        self._workers: dict[str, Thread] = {}
        # A per-consumer re-entrant gate serializes callback execution with OFF.
        # Re-entrancy is required because callbacks may retire themselves.
        self._callback_gates: dict[str, RLock] = {}
        self._original_publish: Callable[[Any], None] | None = None
        self._publish_wrapper: Callable[[Any], None] | None = None
        self._attached = False
        self._closed = False
        self._records_dispatched = 0
        self._queue_dropped: dict[str, int] = {}
        self._callback_errors: dict[str, int] = {}
        self._queue_wait_samples: dict[str, int] = {}
        self._last_queue_wait_ns: dict[str, int] = {}
        self._max_queue_wait_ns: dict[str, int] = {}
        # Epochs fence records already queued when a consumer or runner restarts.
        self._manager_generation = 0
        self._consumer_generations: dict[str, int] = {}

    def attach(self) -> None:
        # Do not acquire the state lock here: on_record calls _publish while
        # holding it, and the wrapper then acquires the manager lock.
        with _ATTACH_LOCK:
            with self._lock:
                if self._closed:
                    raise RuntimeError("local feed manager is closed")
                if self._attached:
                    return
                owner = getattr(self.state, _OWNER_ATTR, None)
                if owner is not None and owner is not self:
                    raise RuntimeError("SharedIndexMarketDataState already has an attached local feed manager")
                original = getattr(self.state, "_publish", None)
                if not callable(original):
                    raise TypeError("SharedIndexMarketDataState must expose its publish callback")
                self._original_publish = original
                self._manager_generation += 1

                def publish(record: Any) -> None:
                    try:
                        original(record)
                    finally:
                        self._on_record(record)

                self._publish_wrapper = publish
                setattr(self.state, _OWNER_ATTR, self)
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
            self._subscriptions[name] = {key.value for key in normalized}
            self._ensure_worker_locked(name)
        return normalized

    def clear_consumer(self, consumer: str) -> None:
        name = str(consumer or "").strip()
        with self._lock:
            self._consumer_generations[name] = self._consumer_generations.get(name, 0) + 1
            self._callbacks.pop(name, None)
            self._subscriptions.pop(name, None)
            stop = self._stops.get(name)
            worker = self._workers.get(name)
            callback_gate = self._callback_gates.get(name)
            self._queues.pop(name, None)
            if stop is not None:
                stop.set()
        # If a callback already passed its first generation check, wait for it
        # to leave its critical section before OFF returns. The generation was
        # advanced above, so a worker waiting to enter the gate will reject it.
        if callback_gate is not None:
            with callback_gate:
                pass
        if worker is not None and worker is not current_thread():
            worker.join(timeout=1.0)
        with self._lock:
            # Keep a still-running worker as a tombstone. A callback may be
            # blocked beyond the bounded join; do not start a second worker
            # with the same consumer identity until that worker has exited.
            if worker is not None and not worker.is_alive():
                if self._workers.get(name) is worker:
                    self._workers.pop(name, None)
                    self._stops.pop(name, None)

    def _ensure_worker_locked(self, consumer: str) -> None:
        worker = self._workers.get(consumer)
        if worker is not None and worker.is_alive():
            stop = self._stops.get(consumer)
            if stop is not None and stop.is_set():
                raise RuntimeError(
                    f"previous worker for consumer {consumer!r} is still stopping"
                )
            return
        queue: Queue[tuple[MarketDataRecord, int, int, int | None, int]] = Queue(maxsize=self.queue_capacity)
        stop = Event()
        worker = Thread(
            target=self._dispatch_loop,
            args=(consumer, queue, stop),
            name=f"shared-index-local-feed-{consumer[:32]}",
            daemon=True,
        )
        self._queues[consumer] = queue
        self._stops[consumer] = stop
        self._callback_gates.setdefault(consumer, RLock())
        self._workers[consumer] = worker
        worker.start()

    def _runner_generation(self) -> int | None:
        # Read the epoch under the same short-lived fence used by Shared
        # Runner ON/OFF and scanner commit guards. The runner's main lifecycle
        # lock is deliberately not acquired on the feed publication hot path.
        generation_lock = getattr(
            self.runner, "_generation_lock", getattr(self.runner, "_lock", None)
        )
        if generation_lock is None:
            value = getattr(self.runner, "_run_generation", None)
        else:
            with generation_lock:
                value = getattr(self.runner, "_run_generation", None)
        return value if isinstance(value, int) and not isinstance(value, bool) else None

    def _on_record(self, record: Any) -> None:
        key = getattr(getattr(record, "instrument", None), "value", "")
        # Snapshot the eligible mailboxes and their lifecycle epochs before
        # waiting for the runner epoch lock. A clear+re-subscribe can happen
        # while that lock is contended; without this first fence, an older
        # in-flight publish could be enqueued into the replacement consumer.
        with self._lock:
            if self._closed:
                return
            manager_generation = self._manager_generation
            targets = tuple(
                (consumer, queue, self._consumer_generations.get(consumer, 0))
                for consumer, queue in self._queues.items()
                if key in self._subscriptions.get(consumer, set())
            )

        # Never wait for the Shared Runner epoch lock while holding the
        # manager lock. Runner lifecycle code may publish while coordinating
        # its own epoch; keeping this lock order flat avoids cross-lock
        # inversion. Dispatch also checks this runner epoch before callbacks.
        runner_generation = self._runner_generation()
        with self._lock:
            if self._closed or manager_generation != self._manager_generation:
                return
            dropped: dict[str, int] = {}
            for consumer, queue, consumer_generation in targets:
                # Revalidate identity and generation after the epoch-lock wait.
                # A mailbox retired and recreated during that wait must never
                # receive a record that was already in flight beforehand.
                if (
                    self._queues.get(consumer) is not queue
                    or self._consumer_generations.get(consumer, 0) != consumer_generation
                    or key not in self._subscriptions.get(consumer, set())
                ):
                    continue
                envelope = (
                    record,
                    manager_generation,
                    consumer_generation,
                    runner_generation,
                    monotonic_ns(),
                )
                try:
                    queue.put_nowait(envelope)
                except Full:
                    evicted = False
                    try:
                        queue.get_nowait()
                        queue.task_done()
                        evicted = True
                    except Empty:
                        # The worker may have drained the queue between
                        # put_nowait() reporting Full and this eviction.
                        pass
                    if evicted:
                        dropped[consumer] = dropped.get(consumer, 0) + 1
                    try:
                        queue.put_nowait(envelope)
                    except Full:
                        # A concurrent consumer-side queue operation can still
                        # reject the new tick; account for that rejection.
                        dropped[consumer] = dropped.get(consumer, 0) + 1
            for consumer, count in dropped.items():
                self._queue_dropped[consumer] = self._queue_dropped.get(consumer, 0) + count

    def _dispatch_loop(
        self, consumer: str, queue: Queue, stop: Event,
    ) -> None:
        try:
            while not stop.is_set():
                try:
                    record = queue.get(timeout=0.1)
                except Empty:
                    continue
                try:
                    record, manager_generation, consumer_generation, runner_generation, enqueued_ns = record
                    queue_wait_ns = max(0, monotonic_ns() - enqueued_ns)
                    with self._lock:
                        self._queue_wait_samples[consumer] = self._queue_wait_samples.get(consumer, 0) + 1
                        self._last_queue_wait_ns[consumer] = queue_wait_ns
                        self._max_queue_wait_ns[consumer] = max(self._max_queue_wait_ns.get(consumer, 0), queue_wait_ns)
                    key = record.instrument.value
                    # Read the runner epoch before taking the manager lock to
                    # avoid manager-lock -> runner-lock ordering in dispatch.
                    current_runner_generation = self._runner_generation()
                    callback_gate = self._callback_gates.get(consumer)
                    if callback_gate is None:
                        continue
                    # OFF advances the generation before taking this gate. A
                    # callback already running completes before clear returns;
                    # a callback not yet admitted observes the new generation.
                    with callback_gate:
                        with self._lock:
                            generation_valid = (
                                not self._closed
                                and not stop.is_set()
                                and manager_generation == self._manager_generation
                                and consumer_generation == self._consumer_generations.get(consumer, 0)
                                and (runner_generation is None or runner_generation == current_runner_generation)
                            )
                            callback = (
                                self._callbacks.get(consumer)
                                if generation_valid and key in self._subscriptions.get(consumer, set())
                                else None
                            )
                        if callback is not None:
                            try:
                                callback(record)
                                with self._lock:
                                    self._records_dispatched += 1
                            except Exception:
                                with self._lock:
                                    self._callback_errors[consumer] = self._callback_errors.get(consumer, 0) + 1
                finally:
                    queue.task_done()
        finally:
            # A stop may arrive while a callback is running. The loop then
            # exits without consuming the remaining mailbox; mark those
            # discarded envelopes complete so Queue.join() cannot remain
            # permanently blocked on work that will never be dispatched.
            while True:
                try:
                    queue.get_nowait()
                except Empty:
                    break
                else:
                    queue.task_done()
            # Self-retirement cannot join its own thread. Reap its tombstone
            # here after the callback has returned, but only if this worker
            # still owns the consumer slot (never remove a replacement worker).
            with self._lock:
                if self._workers.get(consumer) is current_thread():
                    self._workers.pop(consumer, None)
                    self._stops.pop(consumer, None)
                    self._queues.pop(consumer, None)
                    self._callback_gates.pop(consumer, None)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            consumers = {
                name: {
                    "queue_depth": queue.qsize(),
                    "queue_capacity": queue.maxsize,
                    "queue_dropped": self._queue_dropped.get(name, 0),
                    "queue_wait_samples": self._queue_wait_samples.get(name, 0),
                    "last_queue_wait_ms": self._last_queue_wait_ns.get(name, 0) / 1e6 if name in self._last_queue_wait_ns else None,
                    "max_queue_wait_ms": self._max_queue_wait_ns.get(name, 0) / 1e6,
                    "callback_errors": self._callback_errors.get(name, 0),
                    "worker_alive": bool(self._workers.get(name) and self._workers[name].is_alive()),
                    "subscription_count": len(self._subscriptions.get(name, set())),
                }
                for name, queue in self._queues.items()
            }
            return {
                "attached": self._attached,
                "closed": self._closed,
                "consumer_count": len(self._callbacks),
                "subscription_count": sum(len(keys) for keys in self._subscriptions.values()),
                "records_dispatched": self._records_dispatched,
                "queue_depth": sum(item["queue_depth"] for item in consumers.values()),
                "queue_capacity_per_consumer": self.queue_capacity,
                "queue_dropped": sum(self._queue_dropped.values()),
                "callback_errors": sum(self._callback_errors.values()),
                "consumers": consumers,
                "owns_broker_websocket": False,
            }

    def close(self) -> None:
        with _ATTACH_LOCK:
            with self._lock:
                if self._closed:
                    return
                self._closed = True
                self._manager_generation += 1
                self._callbacks.clear()
                self._subscriptions.clear()
                for stop in self._stops.values():
                    stop.set()
                workers = tuple(self._workers.values())
                self._queues.clear()
                self._stops.clear()
                self._workers.clear()
                if self._attached and self._publish_wrapper is not None and self._original_publish is not None:
                    if getattr(self.state, "_publish", None) is self._publish_wrapper:
                        self.state._publish = self._original_publish
                if getattr(self.state, _OWNER_ATTR, None) is self:
                    delattr(self.state, _OWNER_ATTR)
                self._attached = False
        for worker in workers:
            if worker is not current_thread():
                worker.join(timeout=1.0)
