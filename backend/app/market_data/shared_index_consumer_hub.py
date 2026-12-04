"""Independent bounded delivery lanes for read-only Shared Runner consumers.

Each registered consumer owns its queue and worker. A slow or failed consumer is
fenced independently; it cannot block the broker callback, state writer, or peers.
The hub owns no broker sockets, subscriptions, strategy rules, or order routing.
"""
from __future__ import annotations

import pickle
from queue import Empty, Full, Queue
from threading import Event, Lock, RLock, Thread
from time import monotonic_ns, sleep
from typing import Any, Callable

from app.backtesting.market_data_replay import MarketDataReplay


class _Consumer:
    def __init__(
        self, name: str, callback: Callable[[Any], Any], capacity: int, *,
        process_isolated: bool = False,
        prepare_callback: Callable[[Any], Any | None] | None = None,
        result_callback: Callable[[Any], None] | None = None,
    ) -> None:
        self.name = name
        self.callback = callback
        self.process_isolated = bool(process_isolated)
        self.prepare_callback = prepare_callback
        self.result_callback = result_callback
        self.queue: Queue = Queue(maxsize=capacity)
        self.thread: Thread | None = None
        self.stopping = False
        self.drain_on_stop = True
        self.failed = False
        self.error: str | None = None
        self.accepted = 0
        self.processed = 0
        self.analytics_submitted = 0
        self.analytics_results_delivered = 0
        self.analytics_skipped = 0
        self.analytics_last_duration_ns = 0
        self.analytics_max_duration_ns = 0
        self.analytics_total_duration_ns = 0
        self.rejected = 0
        self.errors = 0
        self.recoveries = 0
        self.max_lag_ns = 0
        self.last_lag_ns = 0
        self.in_flight = 0
        self.retry_lock = Lock()
        self.retry_record: tuple[Any, int, int | None] | None = None
        self.last_journal_sequence: int | None = None
        self.durable_journal: Any | None = None
        self.replay_page_size = 256
        self.wakeup = Event()
        self.checkpoint_sequence = 0
        self.record_filter: Callable[[Any], bool] | None = None
        self.filtered = 0
        self.replay_pages = 0
        self.replay_rows = 0
        self.last_replay_page_size = 0
        self.last_replay_duration_ns = 0
        self.total_replay_duration_ns = 0
        self.last_record_commit_duration_ns = 0
        self.max_record_commit_duration_ns = 0
        self.replay_started_ns = 0


class SharedIndexConsumerHub:
    """Fan out immutable market observations using one bounded worker per consumer."""

    def __init__(self, *, default_capacity: int = 1024, analytics_executor: Any | None = None) -> None:
        if isinstance(default_capacity, bool) or not isinstance(default_capacity, int) or default_capacity < 1:
            raise ValueError("default_capacity must be a positive integer")
        self._capacity = default_capacity
        self._analytics_executor = analytics_executor
        self._lock = RLock()
        self._consumers: dict[str, _Consumer] = {}
        self._running = False

    def configure_analytics_executor(self, executor: Any | None) -> None:
        """Attach the bounded process lane before the hub starts delivering."""
        if executor is not None and not callable(getattr(executor, "submit", None)):
            raise ValueError("analytics_executor must provide submit()")
        with self._lock:
            if self._running:
                raise RuntimeError("analytics executor must be configured before the consumer hub starts")
            self._analytics_executor = executor

    def register(
        self, name: str, callback: Callable[[Any], Any], *,
        capacity: int | None = None,
        process_isolated: bool = False,
        prepare_callback: Callable[[Any], Any | None] | None = None,
        result_callback: Callable[[Any], None] | None = None,
    ) -> None:
        """Register a bounded lane.

        Process-isolated result callbacks execute in the parent consumer thread.
        If a result callback raises, the source record is retried and the
        process calculation may run again; result callbacks must therefore be
        idempotent. Keep preparation/result handling lightweight and bounded.
        """
        key = str(name).strip()
        size = self._capacity if capacity is None else capacity
        if not key or not callable(callback):
            raise ValueError("consumer name and callback are required")
        if not isinstance(process_isolated, bool):
            raise TypeError("process_isolated must be a bool")
        if process_isolated and self._analytics_executor is None:
            raise ValueError("process-isolated consumer requires analytics_executor")
        if not process_isolated and (prepare_callback is not None or result_callback is not None):
            raise ValueError("prepare_callback and result_callback require process_isolated=True")
        if prepare_callback is not None and not callable(prepare_callback):
            raise ValueError("prepare_callback must be callable")
        if result_callback is not None and not callable(result_callback):
            raise ValueError("result_callback must be callable")
        if process_isolated:
            try:
                pickle.dumps(callback)
            except Exception as exc:
                raise ValueError(
                    "process-isolated worker callback must be pickleable"
                ) from exc
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise ValueError("consumer capacity must be a positive integer")
        with self._lock:
            if key in self._consumers:
                raise ValueError(f"consumer already registered: {key}")
            consumer = _Consumer(
                key, callback, size, process_isolated=process_isolated,
                prepare_callback=prepare_callback, result_callback=result_callback,
            )
            self._consumers[key] = consumer
            if self._running:
                self._start_worker_locked(consumer)

    def register_durable(self, name: str, callback: Callable[[Any], None], journal: Any, *, page_size: int = 256, record_filter: Callable[[Any], bool] | None = None) -> None:
        """Register an ordered journal-backed consumer with restart-safe progress.

        Live notifications only wake this worker; the durable journal is the
        source of truth. Callback success precedes the FULL-sync checkpoint.
        A crash between those operations can replay one event, so callbacks
        must be idempotent.
        """
        key = str(name).strip()
        if not key or not callable(callback) or journal is None:
            raise ValueError("consumer name, callback, and journal are required")
        if record_filter is not None and not callable(record_filter):
            raise ValueError("record_filter must be callable when provided")
        if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= 10000:
            raise ValueError("replay page_size must be between 1 and 10000")
        with self._lock:
            if key in self._consumers:
                raise ValueError(f"consumer already registered: {key}")
            consumer = _Consumer(key, callback, self._capacity)
            consumer.durable_journal = journal
            consumer.replay_page_size = page_size
            consumer.record_filter = record_filter
            consumer.checkpoint_sequence = journal.load_consumer_checkpoint(key)
            self._consumers[key] = consumer
            if self._running:
                self._start_worker_locked(consumer)

    def unregister(self, name: str, *, timeout: float = 5.0) -> bool:
        with self._lock:
            consumer = self._consumers.get(str(name))
            if consumer is None:
                return True
            consumer.stopping = True
            consumer.wakeup.set()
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
        consumer.drain_on_stop = True
        target = self._run_durable if consumer.durable_journal is not None else self._run
        consumer.thread = Thread(target=target, args=(consumer,),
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
        """Restart a failed worker from its retained queue or durable checkpoint.

        Both modes are at-least-once: a callback may be repeated after failure
        or a crash before checkpoint commit. Callbacks must be idempotent.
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
            # Reload the durable cursor before clearing FAILED. If checkpoint
            # storage is temporarily unavailable, leave the consumer fenced so
            # the supervisor can retry instead of reporting a false STOPPED lane.
            recovered_checkpoint = None
            if consumer.durable_journal is not None:
                try:
                    recovered_checkpoint = consumer.durable_journal.load_consumer_checkpoint(
                        consumer.name
                    )
                except Exception as exc:
                    consumer.error = (
                        f"durable checkpoint reload failed: {type(exc).__name__}: {exc}"
                    )[:240]
                    consumer.errors += 1
                    raise RuntimeError(
                        f"durable consumer checkpoint reload failed: {consumer.name}"
                    ) from exc
            consumer.failed = False
            consumer.stopping = not self._running
            if consumer.durable_journal is not None:
                consumer.checkpoint_sequence = recovered_checkpoint
                consumer.wakeup.set()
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
                if consumer.durable_journal is not None:
                    consumer.accepted += 1
                    consumer.wakeup.set()
                    results[consumer.name] = True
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
    def _run_durable(consumer: _Consumer) -> None:
        """Replay the journal's global arrival order and checkpoint per success."""
        journal = consumer.durable_journal
        if consumer.replay_started_ns == 0:
            consumer.replay_started_ns = monotonic_ns()
        while True:
            # A durable reader has no in-memory backlog to drain: the journal
            # remains authoritative and a later worker resumes from the last
            # committed checkpoint. On stop, finish only the current callback
            # and its checkpoint; do not consume another journal row.
            if consumer.stopping:
                return
            consumer.wakeup.clear()
            try:
                page_started_ns = monotonic_ns()
                page = journal.replay_all_arrivals_page(
                    after_sequence=consumer.checkpoint_sequence,
                    limit=consumer.replay_page_size,
                )
                events = tuple(page.get("events") or ())
                consumer.replay_pages += 1
                consumer.last_replay_page_size = len(events)
                consumer.last_replay_duration_ns = max(0, monotonic_ns() - page_started_ns)
                consumer.total_replay_duration_ns += consumer.last_replay_duration_ns
                if not events:
                    if consumer.stopping:
                        return
                    # Polling discovers spool rows committed after their
                    # fsync acknowledgement even when no wakeup was emitted.
                    consumer.wakeup.wait(0.25)
                    continue
                for row in events:
                    if consumer.stopping:
                        return
                    sequence = getattr(row, "sequence", None)
                    if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence <= consumer.checkpoint_sequence:
                        raise RuntimeError("journal replay returned a missing or non-monotonic arrival sequence")
                    record = MarketDataReplay.to_market_record(row)
                    consumer.in_flight += 1
                    callback_started_ns = monotonic_ns()
                    try:
                        # Apply current subscription ownership before callback.
                        # Filter exceptions fence the consumer without advancing.
                        eligible = consumer.record_filter is None or consumer.record_filter(record)
                        if eligible:
                            consumer.callback(record)
                        else:
                            consumer.filtered += 1
                        persisted = journal.save_consumer_checkpoint(consumer.name, sequence)
                        if persisted < sequence:
                            raise RuntimeError("durable consumer checkpoint did not advance")
                    finally:
                        record_commit_duration_ns = max(0, monotonic_ns() - callback_started_ns)
                        consumer.last_record_commit_duration_ns = record_commit_duration_ns
                        consumer.max_record_commit_duration_ns = max(
                            consumer.max_record_commit_duration_ns, record_commit_duration_ns
                        )
                        consumer.in_flight -= 1
                    consumer.checkpoint_sequence = sequence
                    consumer.last_journal_sequence = sequence
                    consumer.processed += 1
                    consumer.replay_rows += 1
                if len(events) < consumer.replay_page_size:
                    consumer.wakeup.wait(0.05)
            except Exception as exc:
                consumer.error = f"{type(exc).__name__}: {exc}"[:240]
                consumer.failed = True
                consumer.errors += 1
                return

    def _run(self, consumer: _Consumer) -> None:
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
                    if consumer.process_isolated:
                        payload = (
                            consumer.prepare_callback(record)
                            if consumer.prepare_callback is not None else record
                        )
                        if payload is None:
                            consumer.analytics_skipped += 1
                        else:
                            future = self._analytics_executor.submit(consumer.callback, payload)
                            if future is None:
                                with consumer.retry_lock:
                                    consumer.retry_record = (record, enqueued_ns, journal_sequence)
                                sleep(0.01)
                                continue
                            consumer.analytics_submitted += 1
                            analytics_started_ns = monotonic_ns()
                            try:
                                result = future.result()
                                if consumer.result_callback is not None:
                                    consumer.result_callback(result)
                                    consumer.analytics_results_delivered += 1
                            finally:
                                analytics_duration_ns = max(
                                    0, monotonic_ns() - analytics_started_ns
                                )
                                consumer.analytics_last_duration_ns = analytics_duration_ns
                                consumer.analytics_max_duration_ns = max(
                                    consumer.analytics_max_duration_ns,
                                    analytics_duration_ns,
                                )
                                consumer.analytics_total_duration_ns += analytics_duration_ns
                    else:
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
                consumer.drain_on_stop = bool(drain)
                consumer.wakeup.set()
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
                "analytics_executor": (self._analytics_executor.snapshot() if self._analytics_executor is not None else None),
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
                        "durable_replay": c.durable_journal is not None,
                        "process_isolated": c.process_isolated,
                        "analytics_submitted": c.analytics_submitted,
                        "analytics_results_delivered": c.analytics_results_delivered,
                        "analytics_skipped": c.analytics_skipped,
                        "analytics_last_duration_ns": c.analytics_last_duration_ns,
                        "analytics_max_duration_ns": c.analytics_max_duration_ns,
                        "analytics_average_duration_ns": (
                            c.analytics_total_duration_ns / c.analytics_submitted
                            if c.analytics_submitted else 0.0
                        ),
                        "checkpoint_sequence": c.checkpoint_sequence if c.durable_journal is not None else None,
                        "filtered": c.filtered if c.durable_journal is not None else 0,
                        "replay_pages": c.replay_pages if c.durable_journal is not None else 0,
                        "replay_rows": c.replay_rows if c.durable_journal is not None else 0,
                        "replay_page_size": c.replay_page_size if c.durable_journal is not None else None,
                        "last_replay_page_size": c.last_replay_page_size if c.durable_journal is not None else None,
                        "last_replay_duration_ns": c.last_replay_duration_ns if c.durable_journal is not None else None,
                        "total_replay_duration_ns": c.total_replay_duration_ns if c.durable_journal is not None else None,
                        "replay_elapsed_ns": (max(0, monotonic_ns() - c.replay_started_ns) if c.durable_journal is not None and c.replay_started_ns else None),
                        "replay_records_per_second": (c.replay_rows * 1_000_000_000 / max(1, monotonic_ns() - c.replay_started_ns) if c.durable_journal is not None and c.replay_started_ns else 0.0),
                        "last_record_commit_duration_ns": c.last_record_commit_duration_ns if c.durable_journal is not None else None,
                        "max_record_commit_duration_ns": c.max_record_commit_duration_ns if c.durable_journal is not None else None,
                        "max_queue_lag_ns": c.max_lag_ns,
                        "last_error": c.error,
                    } for c in consumers
                },
            }
