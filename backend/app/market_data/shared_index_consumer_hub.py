"""Independent bounded delivery lanes for read-only Shared Runner consumers.

Each registered consumer owns its queue and worker. A slow or failed consumer is
fenced independently; it cannot block the broker callback, state writer, or peers.
The hub owns no broker sockets, subscriptions, strategy rules, or order routing.
"""
from __future__ import annotations

from collections import deque
from queue import Empty, Full, Queue, SimpleQueue
from threading import Event, Lock, RLock, Thread
from time import monotonic_ns, thread_time_ns
from typing import Any, Callable

from app.backtesting.market_data_replay import MarketDataReplay


class _PrimaryDeliveryQueue:
    """Bounded FIFO on the non-waiting SimpleQueue producer path.

    The hub serializes primary publishers. Capacity tokens use the documented
    thread-safe deque append/popleft operations; a token is returned only
    after a get (or an unsuccessful put). No qsize/check-then-put race and no
    Queue condition mutex shared with a diagnostic or a waiting scanner.
    Shutdown uses the owned worker join, not Queue.join/task tracking.
    """

    def __init__(self, capacity: int) -> None:
        self.maxsize = capacity
        self._slots = deque([None] * capacity)
        self._items = SimpleQueue()

    def put_nowait(self, item) -> None:
        try:
            self._slots.popleft()
        except IndexError:
            raise Full from None
        try:
            self._items.put_nowait(item)
        except BaseException:
            self._slots.append(None)
            raise

    def get(self, block=True, timeout=None):
        item = self._items.get(block=block, timeout=timeout)
        self._slots.append(None)
        return item

    def get_nowait(self):
        return self.get(block=False)

    def qsize(self):
        # A reserved-but-not-yet-published slot can appear in diagnostics.
        return self.maxsize - len(self._slots)

    def empty(self):
        return self._items.empty()

    def task_done(self):
        # SimpleQueue does not track unfinished tasks; the hub always joins
        # its owned worker and separately retains the retry/in-flight slot.
        pass


class _Consumer:
    def __init__(self, name: str, callback: Callable[[Any], None], capacity: int,
                 *, primary_live: bool = False) -> None:
        self.name = name
        self.primary_live = primary_live
        self.primary_admission_paused = primary_live
        self.primary_retiring = False
        self.callback = callback
        self.queue = _PrimaryDeliveryQueue(capacity) if primary_live else Queue(maxsize=capacity)
        self.thread: Thread | None = None
        self.stopping = False
        self.drain_on_stop = True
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
        # Worker-local CPU, not process CPU or elapsed I/O wait. Counters
        # survive recovery and never require the publisher's hub lock.
        self.replay_scan_cpu_ns = 0
        self.delivery_cpu_ns = 0
        self.delivery_wall_ns = 0
        self.delivery_attempts = 0
        # Live callback completion telemetry; no durable ACK or publisher lock.
        self.live_receive_to_callback_count = 0
        self.live_receive_to_callback_clock_unavailable = 0
        self.live_receive_to_callback_over_500ms = 0
        self.live_receive_to_callback_max_ns = 0
        self.live_receive_to_callback_last_ns = None
        self.last_record_commit_duration_ns = 0
        self.max_record_commit_duration_ns = 0
        self.replay_started_ns = 0
        self.last_empty_replay_watermark = 0
        self.last_empty_replay_at_ns = 0
        self.latest_observed_reservation: int | None = None
        self.commit_wakeup_registered = False
        self.commit_notification_errors = 0
        self.unexpected_worker_exits = 0
        self.latest_commit_generation: int | None = None
        self.latest_local_committed_sequence: int | None = None
        self.last_empty_commit_generation: int | None = None
        self.commit_throttle_bypasses = 0
        self.empty_replay_pages = 0
        self.phase = "IDLE"
        self.phase_started_ns = monotonic_ns()
        self.projection_pending_records = 0
        self.projection_scan_pages = 1
        self.projection_record_limit = 256
        self.last_projection_global_rows = 0
        self.last_projection_record_count = 0
        self.last_projection_replay_pages = 0
        self.projection_checkpoint_batches = 0
        self.last_projection_duration_ns = 0
        self.max_projection_duration_ns = 0
        self.projection_callback: Callable[[tuple[Any, ...], Callable[[], bool]], None] | None = None
        self.projection_guard: Callable[[], None] | None = None
        self.sequenced_projection = False
        self.projection_worker_context = None
        self.projection_stream_id: str | None = None

    def set_phase(self, phase: str) -> None:
        self.phase = phase
        self.phase_started_ns = monotonic_ns()


class SharedIndexConsumerHub:
    """Fan out immutable market observations using one bounded worker per consumer."""

    def __init__(self, *, default_capacity: int = 1024) -> None:
        if isinstance(default_capacity, bool) or not isinstance(default_capacity, int) or default_capacity < 1:
            raise ValueError("default_capacity must be a positive integer")
        self._capacity = default_capacity
        self._lock = RLock()
        # A short primary-only publication domain. Registry operations may
        # hold _lock across thread startup or durable wakeups, but never hold
        # _primary_lock across either. Workers and diagnostics never take it.
        self._primary_lock = Lock()
        self._primary_targets: tuple[_Consumer, ...] = ()
        self._consumers: dict[str, _Consumer] = {}
        self._running = False
        # Per-name reservations keep SQLite I/O outside the fan-out lock.
        self._checkpoint_operations: dict[str, dict[str, Any]] = {}
        self._checkpoint_epoch = 0

    def _refresh_primary_targets_locked(self) -> None:
        # Called with the registry lock held; build the immutable snapshot
        # before taking the short publication gate. No worker or I/O here.
        targets = tuple(c for c in self._consumers.values() if c.primary_live) if self._running else ()
        with self._primary_lock:
            self._primary_targets = targets

    def _pause_primary_locked(self, consumer: _Consumer, paused: bool) -> None:
        if consumer.primary_live:
            with self._primary_lock:
                consumer.primary_admission_paused = paused or consumer.primary_retiring

    def register(self, name: str, callback: Callable[[Any], None], *, capacity: int | None = None, primary_live: bool = False) -> None:
        key = str(name).strip()
        size = self._capacity if capacity is None else capacity
        if not key or not callable(callback):
            raise ValueError("consumer name and callback are required")
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise ValueError("consumer capacity must be a positive integer")
        with self._lock:
            if key in self._consumers or key in self._checkpoint_operations:
                raise ValueError(f"consumer already registered or reserved: {key}")
            consumer = _Consumer(key, callback, size, primary_live=primary_live)
            self._consumers[key] = consumer
            if self._running:
                self._start_worker_for_live_hub_locked(consumer)
                if primary_live:
                    self._refresh_primary_targets_locked()

    def register_durable(self, name: str, callback: Callable[[Any], None], journal: Any, *, page_size: int = 256, record_filter: Callable[[Any], bool] | None = None, projection_callback: Callable[[tuple[Any, ...], Callable[[], bool]], None] | None = None, projection_guard: Callable[[], None] | None = None, projection_scan_pages: int = 1, projection_record_limit: int | None = None, sequenced_projection: bool = False, projection_worker_context=None) -> None:
        """Register an ordered journal-backed consumer with restart-safe progress.

        Live notifications only wake this worker; the durable journal is the
        source of truth. Callback success precedes the FULL-sync checkpoint.
        A crash between those operations can replay one event, so callbacks
        must be idempotent. Projection consumers may coalesce a bounded
        number of globally ordered pages into one materialization, while a
        separate record limit bounds the matching records handed to the sink.
        """
        key = str(name).strip()
        if not key or not callable(callback) or journal is None:
            raise ValueError("consumer name, callback, and journal are required")
        if record_filter is not None and not callable(record_filter):
            raise ValueError("record_filter must be callable when provided")
        if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= 10000:
            raise ValueError("replay page_size must be between 1 and 10000")
        if projection_callback is not None and not callable(projection_callback):
            raise ValueError("projection_callback must be callable")
        if projection_guard is not None and (projection_callback is None or not callable(projection_guard)):
            raise ValueError("projection_guard requires a callable projection callback")
        if isinstance(projection_scan_pages, bool) or not isinstance(projection_scan_pages, int) or not 1 <= projection_scan_pages <= 4:
            raise ValueError("projection_scan_pages must be between 1 and 4")
        record_limit = page_size if projection_record_limit is None else projection_record_limit
        if isinstance(record_limit, bool) or not isinstance(record_limit, int) or not 1 <= record_limit <= 10000:
            raise ValueError("projection_record_limit must be between 1 and 10000")
        if projection_callback is None and (projection_scan_pages != 1 or projection_record_limit is not None):
            raise ValueError("projection limits require a projection callback")
        if type(sequenced_projection) is not bool or (sequenced_projection and (
                projection_callback is None or not callable(getattr(journal, "try_external_replay_manifest", None)))):
            raise ValueError("sequenced projection requires a callback and committed stream manifest")
        if projection_worker_context is not None and (not sequenced_projection or not callable(projection_worker_context)):
            raise ValueError("worker context requires sequenced projection")
        consumer = _Consumer(key, callback, self._capacity)
        consumer.projection_worker_context = projection_worker_context
        consumer.sequenced_projection = sequenced_projection
        consumer.projection_scan_pages = projection_scan_pages
        consumer.projection_record_limit = record_limit
        consumer.durable_journal = journal
        consumer.replay_page_size = page_size
        consumer.record_filter = record_filter
        consumer.projection_callback = projection_callback
        consumer.projection_guard = projection_guard
        with self._lock:
            if key in self._consumers or key in self._checkpoint_operations:
                raise ValueError(f"consumer already registered or reserved: {key}")
            operation = {"epoch": self._checkpoint_epoch, "cancelled": False}
            self._checkpoint_operations[key] = operation
        try:
            checkpoint = journal.load_consumer_checkpoint(key)
            with self._lock:
                if operation["cancelled"] or operation["epoch"] != self._checkpoint_epoch:
                    raise RuntimeError(f"durable consumer registration invalidated: {key}")
                consumer.checkpoint_sequence = checkpoint
                self._consumers[key] = consumer
                try:
                    if self._running:
                        self._start_worker_locked(consumer)
                except Exception:
                    self._consumers.pop(key, None)
                    raise
        finally:
            with self._lock:
                if self._checkpoint_operations.get(key) is operation:
                    self._checkpoint_operations.pop(key, None)

    def unregister(self, name: str, *, timeout: float = 5.0) -> bool:
        with self._lock:
            key = str(name)
            operation = self._checkpoint_operations.get(key)
            if operation is not None:
                operation["cancelled"] = True
            consumer = self._consumers.get(key)
            if consumer is None:
                return operation is None
            # Serialize the retirement fence with primary admission, not
            # with a potentially blocked callback or worker join.
            if consumer.primary_live:
                with self._primary_lock:
                    consumer.stopping = True
                    consumer.primary_retiring = True
                    consumer.primary_admission_paused = True
            else:
                consumer.stopping = True
            consumer.wakeup.set()
            thread = consumer.thread
        if thread is not None:
            thread.join(timeout=max(0.0, timeout))
            if thread.is_alive():
                return False
        with self._lock:
            if self._consumers.get(consumer.name) is consumer:
                self._consumers.pop(consumer.name, None)
                if consumer.primary_live:
                    self._refresh_primary_targets_locked()
            return consumer.name not in self._checkpoint_operations

    def _start_worker_locked(self, consumer: _Consumer) -> None:
        if consumer.thread is not None and consumer.thread.is_alive():
            return
        if consumer.failed or consumer.primary_retiring:
            return
        consumer.stopping = False
        consumer.drain_on_stop = True
        target = self._run_durable if consumer.durable_journal is not None else self._run
        consumer.thread = Thread(target=target, args=(consumer,),
                                 name=f"shared-index-consumer-{consumer.name}", daemon=True)
        consumer.thread.start()

    def _start_worker_for_live_hub_locked(self, consumer: _Consumer) -> None:
        self._pause_primary_locked(consumer, True)
        try:
            self._start_worker_locked(consumer)
        except Exception as exc:
            if not consumer.primary_live:
                raise  # legacy/durable owner startup semantics unchanged
            # A secondary strategy cannot veto the sole feed owner's startup.
            # Thread.start may have failed before an ident was allocated.
            # Retain any actually running handle so STOP cannot lose it.
            if consumer.thread is not None and consumer.thread.ident is None:
                consumer.thread = None
            consumer.failed = True
            consumer.error = f"primary consumer startup failed: {type(exc).__name__}: {exc}"[:240]
            consumer.errors += 1
        finally:
            self._pause_primary_locked(consumer, False)

    def start(self) -> None:
        with self._lock:
            if self._running:
                return
            # A timed-out stop may leave a consumer callback executing.
            # Retain legacy startup semantics; explicitly primary secondary
            # workers can remain locally fenced without blocking healthy peers.
            draining = [
                consumer for consumer in self._consumers.values()
                if consumer.stopping and consumer.thread is not None and consumer.thread.is_alive()
            ]
            legacy_draining = [c.name for c in draining if not c.primary_live]
            if legacy_draining:
                raise RuntimeError(
                    "consumer workers are still draining; retry start after they exit: "
                    + ", ".join(sorted(legacy_draining))
                )
            # Explicit primary-live consumers are secondary owners. An old
            # scanner callback still draining cannot veto healthy peers'
            # restart. Keep the old handle fenced until explicit recovery,
            # never start a replacement over a still-running callback.
            for consumer in draining:
                self._pause_primary_locked(consumer, True)
                if not consumer.failed:
                    consumer.error = "previous primary consumer worker still draining"
                    consumer.failed = True
                    consumer.errors += 1
            self._running = True
            self._refresh_primary_targets_locked()
            for consumer in self._consumers.values():
                if consumer not in draining:
                    self._start_worker_for_live_hub_locked(consumer)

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
            if not consumer.failed or consumer.primary_retiring or key in self._checkpoint_operations:
                return False
            if consumer.thread is not None and consumer.thread.is_alive():
                return False
            if consumer.durable_journal is None:
                return self._finish_recovery_locked(consumer, None)
            operation = {"epoch": self._checkpoint_epoch, "cancelled": False}
            self._checkpoint_operations[key] = operation
        try:
            try:
                checkpoint = consumer.durable_journal.load_consumer_checkpoint(key)
            except Exception as exc:
                with self._lock:
                    if self._consumers.get(key) is consumer and not operation["cancelled"]:
                        consumer.error = (
                            f"durable checkpoint reload failed: {type(exc).__name__}: {exc}"
                        )[:240]
                        consumer.errors += 1
                raise RuntimeError(f"durable consumer checkpoint reload failed: {key}") from exc
            with self._lock:
                if (operation["cancelled"] or operation["epoch"] != self._checkpoint_epoch
                        or self._consumers.get(key) is not consumer or not consumer.failed
                        or (consumer.thread is not None and consumer.thread.is_alive())):
                    return False
                return self._finish_recovery_locked(consumer, checkpoint)
        finally:
            with self._lock:
                if self._checkpoint_operations.get(key) is operation:
                    self._checkpoint_operations.pop(key, None)

    def _finish_recovery_locked(self, consumer: _Consumer, checkpoint: int | None) -> bool:
        # Do not accept fresh primary deliveries while Thread.start is in
        # progress. Peers keep receiving; retained FIFO/retry runs first.
        self._pause_primary_locked(consumer, True)
        consumer.failed = False
        consumer.stopping = not self._running
        if consumer.durable_journal is not None:
            consumer.checkpoint_sequence = checkpoint
            consumer.wakeup.set()
        try:
            if self._running:
                self._start_worker_locked(consumer)
        except Exception as exc:
            if consumer.thread is not None and consumer.thread.ident is None:
                consumer.thread = None
            consumer.failed = True
            consumer.stopping = True
            consumer.errors += 1
            consumer.error = f"consumer recovery failed: {type(exc).__name__}: {exc}"[:240]
            raise
        finally:
            self._pause_primary_locked(consumer, False)
        consumer.recoveries += 1
        return True

    def _publish_primary(self, record: Any, journal_sequence: int | None) -> dict[str, bool]:
        results = {}
        # Only nonblocking bounded enqueue and plain state transitions here.
        # Never acquire registry, retry, diagnostic or disk locks.
        with self._primary_lock:
            for consumer in self._primary_targets:
                if consumer.failed or consumer.stopping or consumer.primary_admission_paused:
                    consumer.rejected += 1
                    results[consumer.name] = False
                    continue
                results[consumer.name] = self._offer_volatile(consumer, record, journal_sequence)
        return results

    @staticmethod
    def _offer_volatile(consumer: _Consumer, record: Any, journal_sequence: int | None) -> bool:
        try:
            consumer.queue.put_nowait((record, monotonic_ns(), journal_sequence))
        except Full:
            consumer.failed = True
            consumer.errors += 1
            consumer.rejected += 1
            consumer.error = "consumer queue full; fenced pending explicit recovery"
            return False
        except Exception as exc:
            # A secondary queue/scheduler failure is local, not a primary
            # projection failure. Never invoke the scanner callback here.
            consumer.failed = True
            consumer.errors += 1
            consumer.rejected += 1
            consumer.error = f"consumer delivery failed: {type(exc).__name__}: {exc}"[:240]
            return False
        consumer.accepted += 1
        return True

    def publish(self, record: Any, *, journal_sequence: int | None = None, primary_live: bool = False) -> dict[str, bool]:
        """Non-blocking fan-out with the durable cursor attached to each delivery.

        This is delivery metadata, not a checkpoint: parallel runner partitions
        can complete out of global journal order, so notifications alone must
        never advance a durable replay cursor.
        """
        if primary_live:
            return self._publish_primary(record, journal_sequence)
        results: dict[str, bool] = {}
        with self._lock:
            if not self._running:
                return results
            consumers = tuple(self._consumers.values())
            for consumer in consumers:
                if consumer.primary_live != primary_live:
                    continue
                if consumer.failed or consumer.stopping:
                    consumer.rejected += 1
                    results[consumer.name] = False
                    continue
                if consumer.durable_journal is not None:
                    consumer.accepted += 1
                    # Spool-only admission cannot make a journal row readable.
                    # Real journals wake subscribers after SQLite commit. Keep
                    # the legacy wakeup behavior for other journal adapters.
                    if not consumer.commit_wakeup_registered:
                        consumer.wakeup.set()
                    results[consumer.name] = True
                    continue
                results[consumer.name] = self._offer_volatile(consumer, record, journal_sequence)
        return results

    @staticmethod
    def _run_durable(consumer: _Consumer) -> None:
        """Attach commit wakeups for this worker lifetime; always detach on exit."""
        journal = consumer.durable_journal
        register = getattr(journal, "register_commit_wakeup", None)
        unregister = getattr(journal, "unregister_commit_wakeup", None)
        state = getattr(journal, "commit_notification_state", None)
        if callable(register) and callable(unregister) and callable(state):
            try:
                register(consumer.wakeup)
                consumer.commit_wakeup_registered = True
            except Exception:
                consumer.commit_notification_errors += 1
        try:
            if consumer.projection_worker_context is None:
                SharedIndexConsumerHub._run_durable_loop(consumer)
            else:
                # SQLite connections and their exclusive lease belong to the
                # actual consumer thread, including every recovery incarnation.
                with consumer.projection_worker_context() as callback:
                    if not callable(callback):
                        raise RuntimeError("projection worker context did not yield a callback")
                    SharedIndexConsumerHub._run_durable_loop(consumer, worker_callback=callback)
        except BaseException as exc:
            # A worker that exits outside the normal callback error path
            # must be recoverable, not silently reported as merely stopped.
            if not consumer.stopping:
                consumer.failed = True
                consumer.errors += 1
                consumer.unexpected_worker_exits += 1
                consumer.error = f"unexpected durable worker exit: {type(exc).__name__}: {exc}"[:240]
        finally:
            if consumer.commit_wakeup_registered:
                consumer.commit_wakeup_registered = False
                try:
                    unregister(consumer.wakeup)
                except Exception:
                    consumer.commit_notification_errors += 1
            consumer.projection_pending_records = 0
            consumer.set_phase("FAILED" if consumer.failed else "STOPPED")

    @staticmethod
    def _read_replay_page(consumer: _Consumer, after: int, limit: int) -> tuple[Any, ...]:
        consumer.set_phase("REPLAY_SCAN")
        started_ns = monotonic_ns()
        cpu_started_ns = thread_time_ns()
        try:
            page = consumer.durable_journal.replay_all_arrivals_page(after_sequence=after, limit=limit)
            events = tuple(page.get("events") or ())
        finally:
            consumer.replay_scan_cpu_ns += max(0, thread_time_ns() - cpu_started_ns)
        consumer.replay_pages += 1
        consumer.last_replay_page_size = len(events)
        consumer.last_replay_duration_ns = max(0, monotonic_ns() - started_ns)
        consumer.total_replay_duration_ns += consumer.last_replay_duration_ns
        if len(events) > limit:
            raise RuntimeError("journal replay exceeded requested page limit")
        if not events:
            consumer.empty_replay_pages += 1
        return events

    @staticmethod
    def _run_durable_loop(consumer: _Consumer, *, worker_callback=None) -> None:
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
                # Read the in-process commit generation BEFORE the scan. A
                # commit racing an empty scan invalidates its throttle even
                # when the reserved sequence has not changed.
                commit_generation = None
                if consumer.commit_wakeup_registered:
                    try:
                        commit_generation, local_sequence = journal.commit_notification_state()
                        consumer.latest_commit_generation = commit_generation
                        consumer.latest_local_committed_sequence = local_sequence
                    except Exception:
                        consumer.commit_notification_errors += 1
                consumer.set_phase("RESERVATION_HINT")
                # Reservation is not a commit watermark. An empty replay may
                # race an uncommitted SQLite batch. Poll as a fallback for
                # external-process commits or unavailable notifications.
                watermark_reader = getattr(journal, "latest_reserved_sequence", None)
                observed_watermark = None
                if callable(watermark_reader):
                    try:
                        observed_watermark = int(watermark_reader())
                        consumer.latest_observed_reservation = observed_watermark
                    except Exception:
                        # Preserve the authoritative replay path if the hint
                        # database is temporarily unavailable.
                        observed_watermark = None
                same_empty_reservation = (
                    observed_watermark is not None
                    and observed_watermark <= consumer.last_empty_replay_watermark
                    and monotonic_ns() - consumer.last_empty_replay_at_ns < 1_000_000_000
                )
                commit_changed = (
                    commit_generation is not None
                    and commit_generation != consumer.last_empty_commit_generation
                )
                if observed_watermark is not None and (
                    observed_watermark <= consumer.checkpoint_sequence
                    or (same_empty_reservation and not commit_changed)
                ):
                    if consumer.stopping:
                        return
                    consumer.set_phase("WAITING_FOR_COMMIT")
                    consumer.wakeup.wait(0.25)
                    continue
                if same_empty_reservation and commit_changed:
                    consumer.commit_throttle_bypasses += 1
                read_limit = consumer.replay_page_size
                if consumer.projection_callback is not None:
                    read_limit = min(read_limit, consumer.projection_record_limit)
                events = SharedIndexConsumerHub._read_replay_page(
                    consumer, consumer.checkpoint_sequence, read_limit,
                )
                if not events:
                    consumer.last_empty_commit_generation = commit_generation
                    if observed_watermark is not None:
                        consumer.last_empty_replay_watermark = max(
                            consumer.last_empty_replay_watermark,
                            observed_watermark,
                        )
                        consumer.last_empty_replay_at_ns = monotonic_ns()
                    if consumer.stopping:
                        return
                    # Polling discovers external commits even if a local
                    # notification was missed or is unsupported.
                    consumer.set_phase("WAITING_FOR_COMMIT")
                    consumer.wakeup.wait(0.25)
                    continue
                if consumer.projection_callback is not None:
                    # Coalesce only a contiguous arrival prefix. Each next
                    # SQL limit is at most the remaining matching-record budget:
                    # even an all-matching page cannot overflow it or skip a tail.
                    # Nothing advances until the entire prefix materializes.
                    sequence = consumer.checkpoint_sequence
                    prefix_after = sequence
                    records = []
                    filtered = 0
                    global_rows = 0
                    pages = 0
                    tail_reached = False
                    started_ns = monotonic_ns()
                    cpu_started_ns = thread_time_ns()
                    scan_cpu_before = consumer.replay_scan_cpu_ns
                    consumer.in_flight += 1
                    try:
                        while True:
                            consumer.set_phase("PROJECTION_FILTER")
                            if consumer.projection_guard is not None:
                                consumer.projection_guard()
                            for row in events:
                                if consumer.stopping:
                                    return
                                incoming = getattr(row, "sequence", None)
                                if isinstance(incoming, bool) or not isinstance(incoming, int) or incoming <= sequence:
                                    raise RuntimeError("journal replay returned a missing or non-monotonic arrival sequence")
                                sequence = incoming
                                record = MarketDataReplay.to_market_record(row)
                                if consumer.record_filter is None or consumer.record_filter(record):
                                    if consumer.sequenced_projection:
                                        from .shared_index_projection_lineage import sequenced_observation
                                        records.append(sequenced_observation(row, record))
                                    else:
                                        records.append(record)
                                else:
                                    filtered += 1
                            global_rows += len(events)
                            pages += 1
                            tail_reached = len(events) < read_limit
                            remaining = consumer.projection_record_limit - len(records)
                            if tail_reached or pages >= consumer.projection_scan_pages or remaining == 0:
                                break
                            if consumer.stopping:
                                return
                            read_limit = min(consumer.replay_page_size, remaining)
                            events = SharedIndexConsumerHub._read_replay_page(consumer, sequence, read_limit)
                        if consumer.stopping:
                            return
                        # Revalidate even when all rows were filtered or a roster
                        # rotated during a later replay scan.
                        if consumer.projection_guard is not None:
                            consumer.projection_guard()
                        if records or consumer.sequenced_projection:
                            consumer.projection_pending_records = len(records)
                            consumer.set_phase("PROJECTION_MATERIALIZATION")
                            projection_started_ns = monotonic_ns()
                            try:
                                if consumer.sequenced_projection:
                                    from .shared_index_projection_lineage import projection_prefix
                                    prefix = projection_prefix(journal.try_external_replay_manifest(),
                                        prefix_after, sequence, tuple(records), consumer.projection_stream_id)
                                    consumer.projection_stream_id = prefix.stream_id
                                    (worker_callback or consumer.projection_callback)(prefix, lambda: consumer.stopping)
                                else:
                                    consumer.projection_callback(tuple(records), lambda: consumer.stopping)
                            finally:
                                elapsed_ns = max(0, monotonic_ns() - projection_started_ns)
                                consumer.last_projection_duration_ns = elapsed_ns
                                consumer.max_projection_duration_ns = max(
                                    consumer.max_projection_duration_ns, elapsed_ns
                                )
                                consumer.projection_pending_records = 0
                        if consumer.stopping:
                            return
                        if consumer.projection_guard is not None:
                            consumer.projection_guard()
                        if consumer.stopping:
                            return
                        consumer.set_phase("CHECKPOINT_COMMIT")
                        if journal.save_consumer_checkpoint(consumer.name, sequence) < sequence:
                            raise RuntimeError("durable projection checkpoint did not advance")
                        consumer.checkpoint_sequence = sequence
                        consumer.last_journal_sequence = sequence
                        consumer.filtered += filtered
                        consumer.processed += global_rows
                        consumer.replay_rows += global_rows
                        consumer.last_projection_global_rows = global_rows
                        consumer.last_projection_record_count = len(records)
                        consumer.last_projection_replay_pages = pages
                        consumer.projection_checkpoint_batches += 1
                    finally:
                        duration_ns = max(0, monotonic_ns() - started_ns)
                        # Projection can perform nested replay pages; exclude
                        # their measured CPU so the scan and delivery totals
                        # do not double-count the same work.
                        consumer.delivery_cpu_ns += max(
                            0, thread_time_ns() - cpu_started_ns
                            - (consumer.replay_scan_cpu_ns - scan_cpu_before)
                        )
                        consumer.delivery_wall_ns += duration_ns
                        consumer.delivery_attempts += 1
                        consumer.last_record_commit_duration_ns = duration_ns
                        consumer.max_record_commit_duration_ns = max(consumer.max_record_commit_duration_ns, duration_ns)
                        consumer.in_flight -= 1
                    if tail_reached:
                        consumer.set_phase("WAITING_FOR_COMMIT")
                        consumer.wakeup.wait(0.05)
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
                    cpu_started_ns = thread_time_ns()
                    consumer.set_phase("DELIVERY_CALLBACK")
                    try:
                        # Apply current subscription ownership before callback.
                        # Filter exceptions fence the consumer without advancing.
                        eligible = consumer.record_filter is None or consumer.record_filter(record)
                        if eligible:
                            consumer.callback(record)
                        else:
                            consumer.filtered += 1
                        consumer.set_phase("CHECKPOINT_COMMIT")
                        persisted = journal.save_consumer_checkpoint(consumer.name, sequence)
                        if persisted < sequence:
                            raise RuntimeError("durable consumer checkpoint did not advance")
                    finally:
                        record_commit_duration_ns = max(0, monotonic_ns() - callback_started_ns)
                        consumer.delivery_cpu_ns += max(0, thread_time_ns() - cpu_started_ns)
                        consumer.delivery_wall_ns += record_commit_duration_ns
                        consumer.delivery_attempts += 1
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
                    consumer.set_phase("WAITING_FOR_COMMIT")
                    consumer.wakeup.wait(0.05)
            except Exception as exc:
                if consumer.stopping and consumer.projection_callback is not None:
                    return
                consumer.error = f"{type(exc).__name__}: {exc}"[:240]
                consumer.failed = True
                consumer.errors += 1
                return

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
                callback_started_ns = monotonic_ns()
                cpu_started_ns = thread_time_ns()
                try:
                    consumer.callback(record)
                except BaseException as exc:
                    # Preserve the failed record outside the bounded queue so
                    # queue pressure cannot silently discard the retry item.
                    with consumer.retry_lock:
                        consumer.retry_record = (record, enqueued_ns, journal_sequence)
                    consumer.error = f"{type(exc).__name__}: {exc}"[:240]
                    consumer.failed = True
                    consumer.errors += 1
                    return
                else:
                    completed_ns = monotonic_ns()
                    lag = max(0, completed_ns - enqueued_ns)
                    received = getattr(record, "received_at_monotonic_ns", None)
                    if type(received) is int and 0 < received <= enqueued_ns:
                        elapsed = completed_ns - received
                        consumer.live_receive_to_callback_count += 1
                        consumer.live_receive_to_callback_over_500ms += int(elapsed > 500_000_000)
                        consumer.live_receive_to_callback_max_ns = max(consumer.live_receive_to_callback_max_ns, elapsed)
                        consumer.live_receive_to_callback_last_ns = elapsed
                    else:
                        consumer.live_receive_to_callback_clock_unavailable += 1
                    consumer.processed += 1
                    if journal_sequence is not None:
                        consumer.last_journal_sequence = journal_sequence
                    consumer.last_lag_ns = lag
                    consumer.max_lag_ns = max(consumer.max_lag_ns, lag)
                finally:
                    consumer.delivery_cpu_ns += max(0, thread_time_ns() - cpu_started_ns)
                    consumer.delivery_wall_ns += max(0, monotonic_ns() - callback_started_ns)
                    consumer.delivery_attempts += 1
                    consumer.in_flight -= 1
            finally:
                if from_queue:
                    consumer.queue.task_done()

    def stop(self, *, timeout: float = 5.0, drain: bool = True) -> bool:
        with self._lock:
            # Retire every primary target before touching queue/retry locks
            # or waking historical consumers. No old snapshot can admit
            # after this gate and no primary publisher waits for drainage.
            with self._primary_lock:
                self._running = False
                self._primary_targets = ()
                for consumer in self._consumers.values():
                    if consumer.primary_live:
                        consumer.stopping = True
                        consumer.primary_admission_paused = True
            self._checkpoint_epoch += 1
            for operation in self._checkpoint_operations.values():
                operation["cancelled"] = True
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
            pending = sorted(self._checkpoint_operations)
        return {
            "enabled": running,
            "consumer_count": len(consumers),
            "checkpoint_operations_pending": pending,
            "consumers": {
                c.name: {
                    "status": "FAILED" if c.failed else "RUNNING" if running and worker_alive else "STOPPED",
                    "worker_alive": worker_alive,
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
                    "live_receive_to_callback_count": c.live_receive_to_callback_count,
                    "live_receive_to_callback_clock_unavailable": c.live_receive_to_callback_clock_unavailable,
                    "live_receive_to_callback_over_500ms": c.live_receive_to_callback_over_500ms,
                    "live_receive_to_callback_max_ns": c.live_receive_to_callback_max_ns,
                    "live_receive_to_callback_last_ns": c.live_receive_to_callback_last_ns,
                    "last_journal_sequence": c.last_journal_sequence,
                    "durable_replay": c.durable_journal is not None,
                    "primary_live": c.primary_live,
                    "primary_admission_paused": c.primary_admission_paused,
                    "primary_retiring": c.primary_retiring,
                    "checkpoint_mode": ("DURABLE_SEQUENCE_PROJECTION" if c.sequenced_projection else
                                        "DURABLE_PROJECTION" if c.projection_callback is not None else "DELIVERY"),
                    "projection_stream_id": c.projection_stream_id,
                    "reserved_sequence_lag": (max(0, c.latest_observed_reservation - c.checkpoint_sequence)
                                              if c.latest_observed_reservation is not None else None),
                    "checkpoint_sequence": c.checkpoint_sequence if c.durable_journal is not None else None,
                    "filtered": c.filtered if c.durable_journal is not None else 0,
                    "replay_pages": c.replay_pages if c.durable_journal is not None else 0,
                    "replay_rows": c.replay_rows if c.durable_journal is not None else 0,
                    "last_empty_replay_watermark": c.last_empty_replay_watermark if c.durable_journal is not None else 0,
                    "commit_wakeup_registered": c.commit_wakeup_registered,
                    "commit_notification_errors": c.commit_notification_errors,
                    "unexpected_worker_exits": c.unexpected_worker_exits,
                    "latest_commit_generation": c.latest_commit_generation,
                    "latest_local_committed_sequence": c.latest_local_committed_sequence,
                    "commit_throttle_bypasses": c.commit_throttle_bypasses,
                    "empty_replay_pages": c.empty_replay_pages,
                    "phase": c.phase if c.durable_journal is not None else None,
                    "phase_age_ns": (max(0, monotonic_ns() - c.phase_started_ns) if c.durable_journal is not None else None),
                    "projection_pending_records": c.projection_pending_records,
                    "projection_scan_pages": c.projection_scan_pages if c.projection_callback is not None else None,
                    "projection_record_limit": c.projection_record_limit if c.projection_callback is not None else None,
                    "last_projection_global_rows": c.last_projection_global_rows,
                    "last_projection_record_count": c.last_projection_record_count,
                    "last_projection_replay_pages": c.last_projection_replay_pages,
                    "projection_checkpoint_batches": c.projection_checkpoint_batches,
                    "last_projection_duration_ns": c.last_projection_duration_ns,
                    "max_projection_duration_ns": c.max_projection_duration_ns,
                    "replay_page_size": c.replay_page_size if c.durable_journal is not None else None,
                    "last_replay_page_size": c.last_replay_page_size if c.durable_journal is not None else None,
                    "last_replay_duration_ns": c.last_replay_duration_ns if c.durable_journal is not None else None,
                    "total_replay_duration_ns": c.total_replay_duration_ns if c.durable_journal is not None else None,
                    "replay_elapsed_ns": (max(0, monotonic_ns() - c.replay_started_ns) if c.durable_journal is not None and c.replay_started_ns else None),
                    "replay_records_per_second": (c.replay_rows * 1_000_000_000 / max(1, monotonic_ns() - c.replay_started_ns) if c.durable_journal is not None and c.replay_started_ns else 0.0),
                    "last_record_commit_duration_ns": c.last_record_commit_duration_ns if c.durable_journal is not None else None,
                    "max_record_commit_duration_ns": c.max_record_commit_duration_ns if c.durable_journal is not None else None,
                    "max_queue_lag_ns": c.max_lag_ns,
                    "replay_scan_cpu_ns": c.replay_scan_cpu_ns,
                    "delivery_cpu_ns": c.delivery_cpu_ns,
                    "delivery_wall_ns": c.delivery_wall_ns,
                    "delivery_attempts": c.delivery_attempts,
                    "last_error": c.error,
                } for c in consumers for worker in (c.thread,)
                for worker_alive in (worker is not None and worker.is_alive(),)
            },
        }


