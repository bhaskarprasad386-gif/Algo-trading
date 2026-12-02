"""Independent bounded delivery lanes for read-only Shared Runner consumers.

Each registered consumer owns its queue and worker. A slow or failed consumer is
fenced independently; it cannot block the broker callback, state writer, or peers.
The hub owns no broker sockets, subscriptions, strategy rules, or order routing.
"""
from __future__ import annotations

from queue import Empty, Full, Queue
from threading import Lock, RLock, Thread
from time import monotonic_ns
from typing import Any, Callable


class _Consumer:
    def __init__(self, name: str, callback: Callable[[Any], None], capacity: int) -> None:
        self.name = name
        self.callback = callback
        self.queue: Queue = Queue(maxsize=capacity)
        self.thread: Thread | None = None
        self.stopping = False
        self.failed = False
        self.error: str | None = None
        self.accepted = 0
        self.processed = 0
        self.rejected = 0
        self.errors = 0
        self.recoveries = 0
        self.max_lag_ns = 0
        self.last_lag_ns = 0
        self.in_flight = 0
        self.retry_lock = Lock()
        self.retry_record: tuple[Any, int, int | None] | None = None
        self.last_journal_sequence: int | None = None


class SharedIndexConsumerHub:
    """Fan out immutable market observations using one bounded worker per consumer."""

    def __init__(self, *, default_capacity: int = 1024) -> None:
        if isinstance(default_capacity, bool) or not isinstance(default_capacity, int) or default_capacity < 1:
            raise ValueError("default_capacity must be a positive integer")
        self._capacity = default_capacity
        self._lock = RLock()
        self._consumers: dict[str, _Consumer] = {}
        self._running = False

    def register(self, name: str, callback: Callable[[Any], None], *, capacity: int | None = None) -> None:
        key = str(name).strip()
        size = self._capacity if capacity is None else capacity
        if not key or not callable(callback):
            raise ValueError("consumer name and callback are required")
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise ValueError("consumer capacity must be a positive integer")
        with self._lock:
            if key in self._consumers:
                raise ValueError(f"consumer already registered: {key}")
            consumer = _Consumer(key, callback, size)
            self._consumers[key] = consumer
            if self._running:
                self._start_worker_locked(consumer)

    def unregister(self, name: str, *, timeout: float = 5.0) -> bool:
        with self._lock:
            consumer = self._consumers.get(str(name))
            if consumer is None:
                return True
            consumer.stopping = True
            thread = consumer.thread
        if thread is not None:
            thread.join(timeout=max(0.0, timeout))
            if thread.is_alive():
                return False
        with self._lock:
            self._consumers.pop(consumer.name, None)
        return True

    def _start_worker_locked(self, consumer: _Consumer) -> None:
        if consumer.thread is not None and consumer.thread.is_alive():
            return
        if consumer.failed:
            return
        consumer.stopping = False
        consumer.thread = Thread(target=self._run, args=(consumer,),
                                 name=f"shared-index-consumer-{consumer.name}", daemon=True)
        consumer.thread.start()

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            # A timed-out stop may leave a consumer callback executing. Do not
            # silently mark the hub running while that generation is still
            # draining: publish() would reject the fenced consumer and no new
            # worker could be started until the old callback exits.
            draining = [
                consumer.name for consumer in self._consumers.values()
                if consumer.stopping and consumer.thread is not None and consumer.thread.is_alive()
            ]
            if draining:
                raise RuntimeError(
                    "consumer workers are still draining; retry start after they exit: "
                    + ", ".join(sorted(draining))
                )
            self._running = True
            for consumer in self._consumers.values():
                self._start_worker_locked(consumer)

    def recover(self, name: str) -> bool:
        """Restart a failed worker and retry its retained in-memory backlog.

        This is at-least-once retry within this process, not durable replay.
        Consumer callbacks must make side effects idempotent.
        """
        key = str(name).strip()
        with self._lock:
            consumer = self._consumers.get(key)
            if consumer is None:
                raise KeyError(f"unknown consumer: {key}")
            if not consumer.failed:
                return False
            if consumer.thread is not None and consumer.thread.is_alive():
                return False
            consumer.failed = False
            consumer.stopping = not self._running
            consumer.recoveries += 1
            if self._running:
                self._start_worker_locked(consumer)
            return True
    def publish(self, record: Any, *, journal_sequence: int | None = None) -> dict[str, bool]:
        """Non-blocking fan-out with the durable cursor attached to each delivery.

        This is delivery metadata, not a checkpoint: parallel runner partitions
        can complete out of global journal order, so notifications alone must
        never advance a durable replay cursor.
        """
        results: dict[str, bool] = {}
        with self._lock:
            if not self._running:
                return results
            consumers = tuple(self._consumers.values())
            for consumer in consumers:
                if consumer.failed or consumer.stopping:
                    consumer.rejected += 1
                    results[consumer.name] = False
                    continue
                try:
                    consumer.queue.put_nowait((record, monotonic_ns(), journal_sequence))
                except Full:
                    consumer.failed = True
                    consumer.errors += 1
                    consumer.rejected += 1
                    consumer.error = "consumer queue full; fenced pending explicit recovery"
                    results[consumer.name] = False
                else:
                    consumer.accepted += 1
                    results[consumer.name] = True
        return results

    @staticmethod
    def _run(consumer: _Consumer) -> None:
        while True:
            # Retry the failed item before newer queued observations. A
            # dedicated slot cannot be displaced by concurrent publishers.
            with consumer.retry_lock:
                retry = consumer.retry_record
                if retry is not None:
                    consumer.retry_record = None
            from_queue = retry is None
            if retry is not None:
                record, enqueued_ns, journal_sequence = retry
            else:
                if consumer.stopping and consumer.queue.empty():
                    return
                try:
                    record, enqueued_ns, journal_sequence = consumer.queue.get(timeout=0.05)
                except Empty:
                    continue
            try:
                if consumer.failed:
                    with consumer.retry_lock:
                        consumer.retry_record = (record, enqueued_ns, journal_sequence)
                    return
                consumer.in_flight += 1
                try:
                    consumer.callback(record)
                except Exception as exc:
                    # Preserve the failed record outside the bounded queue so
                    # queue pressure cannot silently discard the retry item.
                    with consumer.retry_lock:
                        consumer.retry_record = (record, enqueued_ns, journal_sequence)
                    consumer.error = f"{type(exc).__name__}: {exc}"[:240]
                    consumer.failed = True
                    consumer.errors += 1
                    return
                else:
                    lag = max(0, monotonic_ns() - enqueued_ns)
                    consumer.processed += 1
                    if journal_sequence is not None:
                        consumer.last_journal_sequence = journal_sequence
                    consumer.last_lag_ns = lag
                    consumer.max_lag_ns = max(consumer.max_lag_ns, lag)
                finally:
                    consumer.in_flight -= 1
            finally:
                if from_queue:
                    consumer.queue.task_done()

    def stop(self, *, timeout: float = 5.0, drain: bool = True) -> bool:
        with self._lock:
            self._running = False
            consumers = tuple(self._consumers.values())
            for consumer in consumers:
                consumer.stopping = True
                if not drain:
                    with consumer.retry_lock:
                        consumer.retry_record = None
                    while True:
                        try:
                            consumer.queue.get_nowait()
                        except Empty:
                            break
                        else:
                            consumer.queue.task_done()
        deadline = monotonic_ns() + int(max(0.0, timeout) * 1_000_000_000)
        for consumer in consumers:
            thread = consumer.thread
            if thread is not None:
                remaining = max(0.0, (deadline - monotonic_ns()) / 1_000_000_000)
                thread.join(remaining)
        return all(c.thread is None or not c.thread.is_alive() for c in consumers)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            consumers = tuple(self._consumers.values())
            running = self._running
            return {
                "enabled": running,
                "consumer_count": len(consumers),
                "consumers": {
                    c.name: {
                        "status": "FAILED" if c.failed else "RUNNING" if running and c.thread is not None and c.thread.is_alive() else "STOPPED",
                        "worker_alive": c.thread is not None and c.thread.is_alive(),
                        "stopping": c.stopping,
                        "queue_depth": c.queue.qsize() + int(c.retry_record is not None),
                        "retry_pending": c.retry_record is not None,
                        "queue_capacity": c.queue.maxsize,
                        "in_flight": c.in_flight,
                        "accepted": c.accepted,
                        "processed": c.processed,
                        "rejected": c.rejected,
                        "errors": c.errors,
                        "recoveries": c.recoveries,
                        "last_queue_lag_ns": c.last_lag_ns,
                        "last_journal_sequence": c.last_journal_sequence,
                        "max_queue_lag_ns": c.max_lag_ns,
                        "last_error": c.error,
                    } for c in consumers
                },
            }
