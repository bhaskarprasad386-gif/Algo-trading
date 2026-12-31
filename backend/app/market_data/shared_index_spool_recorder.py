"""Crash-recoverable background recorder for the Shared Index durable spool.

The callback path acknowledges only after an fsynced spool frame. A single
recorder thread batches frames into the existing FULL-sync SQLite journal and
advances its checkpoint only after the database transaction commits.
"""
from __future__ import annotations

import json
import math
import os
from collections import deque
from itertools import islice
from pathlib import Path
from threading import Condition, Event, Lock, Thread
from time import monotonic, monotonic_ns, thread_time_ns, time_ns
from typing import Any, Callable


def _percentile_ms(samples: deque[int], percentile: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, int(math.ceil((percentile / 100.0) * len(ordered))) - 1))
    return round(ordered[index] / 1_000_000.0, 3)

from .arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator

from app.market_data.contracts import (
    InstrumentKey, InstrumentType, MarketDataRecord, OptionType,
)
from .shared_index_admission_continuation import (
    OPTIONS_BACKLOG, AdmissionTicket, notify_admission_wakeups,
)
from .shared_index_durable_spool import SharedIndexDurableSpool, SpoolFullError
from .shared_index_segmented_spool import SharedIndexSegmentedSpool
from .shared_index_event_transport import PRODUCTION_SYNC_PARTITION_COUNTS


def _append_collector_needs_wake(previous: int, current: int, target: int) -> bool:
    """Wake only on an empty-to-nonempty or ready-threshold transition."""
    return previous == 0 or previous < target <= current


def _synchronous_lane_group_ready(keys, *, pressured: bool = False) -> bool:
    """Flush a full synchronous lane instead of waiting for unavailable keys.

    Shared index has two spot and two futures keys; the options worker pool
    has a fixed production parallelism. A synchronous worker cannot offer
    another observation until its current durable receipt settles. This only
    changes grouping, never FIFO order, capacity or the durability contract.
    """
    unique = {"index": set(), "future": set(), "option": set()}
    for kind, exchange, segment, token in keys:
        if kind not in unique:
            return False
        unique[kind].add((exchange, segment, token))
    # A full core cohort is an early release only when storage is healthy
    # or no options are waiting. Under measured slow writes, repeatedly
    # spending an fsync on a tiny mixed group starves the high-volume options
    # lane. Continue collecting toward the unchanged record target/deadline.
    core_ready = len(unique["index"]) >= 2 and len(unique["future"]) >= 2
    return ((core_ready and (not pressured or not unique["option"]))
            or len(unique["option"]) >= PRODUCTION_SYNC_PARTITION_COUNTS["options"])


def _embedded_append_ready(pending: list[dict[str, Any]], target: int, *, pressured: bool = False) -> bool:
    if len(pending) >= target:
        return True
    if len(pending) < 4:
        return False
    # Mixed groups under pressure need a full distinct options cohort.
    # An option at either edge rules out core-only release in O(1).
    if (pressured and len(pending) < PRODUCTION_SYNC_PARTITION_COUNTS["options"]
            and (pending[-1]["record_payload"].get("instrument_type") == "option"
                 or pending[0]["record_payload"].get("instrument_type") == "option")):
        return False
    return _synchronous_lane_group_ready(
        ((row.get("instrument_type"), row.get("exchange"), row.get("segment"), row.get("token"))
         for request in pending for row in (request["record_payload"],)),
        pressured=pressured,
    )


class SpoolRecorderError(RuntimeError):
    """The background recorder failed and admission is fenced until recovery."""


class SpoolBackpressureError(SpoolRecorderError):
    """Transient spool or IPC queue capacity exhaustion; recorder remains healthy."""


class SharedIndexSpoolRecorder:
    """One bounded-memory, ordered SQLite recorder over an append-only spool."""

    COMPACTION_THRESHOLD_BYTES = 16 * 1024 * 1024
    # Defer optional legacy copy/rename work during active ingress, but
    # never defer at the smaller of 64 MiB or half the configured cap.
    COMPACTION_PRESSURE_BYTES = 64 * 1024 * 1024
    # Receive IDs are opaque deduplication identities, not journal sequence
    # numbers. Use the existing bounded maximum to halve FULL-sync ledger
    # refill frequency during sustained ingress; unused IDs remain burned.
    RECEIVE_IDENTITY_BLOCK_SIZE = 4096
    # Bounded group-commit tuning: after a slow durable exchange, an
    # 8ms collection cap amortizes fsyncs at paced ingress. This is not an ACK
    # deadline extension. The oldest request owns the fixed deadline, ready
    # groups flush immediately, and the 64-record hard bound is unchanged.
    # Exclusive IPC owners bypass this collector entirely.
    APPEND_READY_GROUP_SIZE = 16
    # Under shared storage pressure, the synchronous transport can have
    # 32 option calls plus two spot and two futures calls in flight.
    # Use the already bounded append window to collect that cohort instead
    # of flushing at sixteen; never expand the 64-record physical group cap.
    PRESSURED_APPEND_READY_GROUP_SIZE = PRODUCTION_SYNC_PARTITION_COUNTS["options"] + 4
    DEFAULT_APPEND_BATCH_WAIT_SECONDS = 0.002
    PRESSURED_APPEND_BATCH_WAIT_SECONDS = 0.008
    APPEND_PRESSURE_ENTER_NS = 5_000_000
    APPEND_PRESSURE_EXIT_NS = 1_000_000
    APPEND_PRESSURE_EXIT_GROUPS = 4
    # Background SQLite/checkpoint coalescing; not the callback fsync window.
    DEFAULT_COMMIT_BATCH_SIZE = 128
    BACKLOG_COMMIT_BATCH_SIZE = 256
    # Recent slow I/O is an independent reason to amortize already durable
    # backlog. Reuse the production checkpoint cadence as a bounded horizon.
    COMMIT_PRESSURE_WINDOW_SECONDS = 0.25
    COMMIT_PRESSURE_ENTER_NS = 25_000_000
    DEFAULT_COMMIT_BATCH_WAIT_SECONDS = 0.012
    ACTIVE_COMMIT_BATCH_WAIT_SECONDS = 0.024
    # Only after a durable SQLite prefix exists and recent storage contention
    # is observed. The live ACK already followed spool fsync; this is bounded
    # journal materialization, not admission or a latency gate extension.
    PRESSURED_COMMIT_BATCH_WAIT_SECONDS = 0.048
    # Production recovery watermark cadence. Committed frames remain in
    # the fsynced spool until the existing crash-safe compaction protocol.
    PRODUCTION_CHECKPOINT_INTERVAL_SECONDS = 0.25
    DEFAULT_CHECKPOINT_MAX_FRAMES = 512
    # Independent historical materialization SLO. This is telemetry, never
    # an ACK deadline, a retention timer, or permission to drop a frame.
    HISTORICAL_MATERIALIZATION_BUDGET_NS = 500_000_000
    # Only time-triggered background cursor fsync may yield briefly to a
    # live durable append. Frame bounds and forced checkpoints never yield.
    CHECKPOINT_APPEND_YIELD_SECONDS = 0.025
    WAL_CHECKPOINT_THRESHOLD_FRAMES = 4096
    # Count committed observations (not physical SQLite WAL pages). A
    # passive checkpoint runs at idle after 4k or under sustained ingress
    # after 8k even if the sender never goes idle. Pinned readers can still
    # prevent completion, so retry at a bounded cadence.
    WAL_CHECKPOINT_MAX_DEFER_FRAMES = 8192
    WAL_CHECKPOINT_RETRY_SECONDS = .25
    WAL_CHECKPOINT_ERROR_RETRY_SECONDS = 1.

    def __init__(
        self,
        spool_path: str,
        commit_batch: Callable[[list[dict[str, Any]]], tuple[bool, ...]],
        *,
        batch_size: int = DEFAULT_COMMIT_BATCH_SIZE,
        batch_wait_seconds: float = DEFAULT_COMMIT_BATCH_WAIT_SECONDS,
        max_spool_bytes: int = 1024 * 1024 * 1024,
        checkpoint_interval_seconds: float = 0.0,
        checkpoint_max_frames: int = DEFAULT_CHECKPOINT_MAX_FRAMES,
        append_batch_wait_seconds: float = DEFAULT_APPEND_BATCH_WAIT_SECONDS,
        append_ack_timeout_seconds: float = 10.0,
        max_pending_append_requests: int = 4096,
        identity_coordinator: SQLiteArrivalSequenceCoordinator | None = None,
        minimum_receive_identity_ns: int = 0,
        receive_identity_block_size: int = RECEIVE_IDENTITY_BLOCK_SIZE,
        segmented_spool: bool = False,
        exclusive_append: bool = False,
        segment_bytes: int = SharedIndexSegmentedSpool.DEFAULT_SEGMENT_BYTES,
        hydrate_record: bool = True,
        wal_checkpoint: Callable[[], Any] | None = None,
        independent_checkpoint: bool = False,
        _startup_progress: Callable[[str], None] | None = None,
    ) -> None:
        if not callable(commit_batch):
            raise TypeError("commit_batch must be callable")
        if wal_checkpoint is not None and not callable(wal_checkpoint):
            raise TypeError("wal_checkpoint must be callable")
        if type(hydrate_record) is not bool:
            raise ValueError("hydrate_record must be boolean")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        if (isinstance(batch_wait_seconds, bool)
                or not isinstance(batch_wait_seconds, (int, float))
                or not math.isfinite(batch_wait_seconds) or batch_wait_seconds < 0):
            raise ValueError("batch_wait_seconds must be finite and non-negative")
        if (isinstance(checkpoint_interval_seconds, bool)
                or not isinstance(checkpoint_interval_seconds, (int, float))
                or not math.isfinite(checkpoint_interval_seconds)
                or not 0 <= checkpoint_interval_seconds <= 1):
            raise ValueError("checkpoint interval must be between 0 and 1 second")
        if type(checkpoint_max_frames) is not int or not 1 <= checkpoint_max_frames <= 4096:
            raise ValueError("checkpoint max frames must be between 1 and 4096")
        if isinstance(max_spool_bytes, bool) or not isinstance(max_spool_bytes, int) or max_spool_bytes < 1:
            raise ValueError("max_spool_bytes must be a positive integer")
        if (isinstance(append_batch_wait_seconds, bool)
                or not isinstance(append_batch_wait_seconds, (int, float))
                or not math.isfinite(append_batch_wait_seconds) or append_batch_wait_seconds < 0):
            raise ValueError("append_batch_wait_seconds must be finite and non-negative")
        if (
            isinstance(append_ack_timeout_seconds, bool)
            or not isinstance(append_ack_timeout_seconds, (int, float))
            or not math.isfinite(append_ack_timeout_seconds)
            or append_ack_timeout_seconds <= 0
        ):
            raise ValueError("append_ack_timeout_seconds must be finite and positive")
        if isinstance(max_pending_append_requests, bool) or not isinstance(max_pending_append_requests, int) or max_pending_append_requests < 1:
            raise ValueError("max_pending_append_requests must be a positive integer")
        if isinstance(minimum_receive_identity_ns, bool) or not isinstance(minimum_receive_identity_ns, int) or minimum_receive_identity_ns < 0:
            raise ValueError("minimum_receive_identity_ns must be a non-negative integer")
        if (
            isinstance(receive_identity_block_size, bool)
            or not isinstance(receive_identity_block_size, int)
            or not 1 <= receive_identity_block_size <= 4096
        ):
            raise ValueError("receive_identity_block_size must be an integer between 1 and 4096")
        if type(segmented_spool) is not bool:
            raise ValueError("segmented_spool must be boolean")
        if type(exclusive_append) is not bool:
            raise ValueError("exclusive_append must be boolean")
        # Only the production coalesced policy has an existing bounded
        # overlap allowance (511 dirty frames + one 512-frame batch).
        # Custom/checkpoint-per-batch callers retain synchronous semantics.
        if type(independent_checkpoint) is not bool or (independent_checkpoint and (
                checkpoint_interval_seconds != self.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
                or checkpoint_max_frames != self.DEFAULT_CHECKPOINT_MAX_FRAMES
                or batch_size != self.DEFAULT_COMMIT_BATCH_SIZE
                or batch_wait_seconds != self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS)):
            raise ValueError("independent checkpoint requires production coalesced policy")
        self._independent_checkpoint = independent_checkpoint
        self._checkpoint_thread: Thread | None = None
        self._checkpoint_claimed_frames = 0
        self._checkpoint_following_since: float | None = None
        self._checkpoint_worker_error: str | None = None
        self._segmented_spool = segmented_spool
        self._exclusive_append = exclusive_append
        self._hydrate_record = hydrate_record
        self._wal_checkpoint = wal_checkpoint
        self._wal_dirty_frames = 0
        self._wal_checkpoint_thread: Thread | None = None
        self._wal_checkpoint_inflight = False
        self._wal_checkpoint_retry_at = 0.
        self._wal_checkpoint_error: str | None = None
        self._direct_started_ns = 0
        maximum_identity = minimum_receive_identity_ns

        def inspect_recovered_identity(payload):
            nonlocal maximum_identity
            identity = payload.get("receive_identity_ns", payload.get("received_at_ns"))
            if isinstance(identity, bool) or not isinstance(identity, int) or identity <= 0:
                raise SpoolRecorderError(
                    "spool frame has invalid receive identity during allocator migration"
                )
            maximum_identity = max(maximum_identity, identity)

        # Nonsegmented production spools already verify every complete frame
        # under the owner lease in _recover_tail. Calculate the exact receive
        # floor in that same pass instead of decoding the entire file twice.
        # Segmented spools keep the original validated replay scan.
        self.spool = (SharedIndexSegmentedSpool(spool_path, max_bytes=max_spool_bytes, segment_bytes=segment_bytes)
                      if segmented_spool else SharedIndexDurableSpool(
                          spool_path, max_bytes=max_spool_bytes,
                          _recovery_payload_callback=(inspect_recovered_identity
                                                      if identity_coordinator is not None else None)))
        self.checkpoint_path = Path(str(spool_path) + ".checkpoint")
        self._commit_batch = commit_batch
        self._batch_size = batch_size
        self._batch_wait_seconds = float(batch_wait_seconds)
        self._previous_commit_full = False
        self._last_storage_pressure_at: float | None = None
        # Last large completed historical I/O stall; bounded recent evidence,
        # not an estimate of the next I/O or a change to the 500ms SLO.
        self._recent_historical_stall: tuple[float, int] | None = None
        self._wake = Event()
        self._stop = Event()
        self._lock = Lock()
        self._append_condition = Condition(self._lock)
        self._append_pending: list[dict[str, Any]] = []
        self._append_in_flight = 0
        self._append_active_requests: list[dict[str, Any]] = []
        self._append_queue_capacity = max_pending_append_requests
        self._append_ready_target = min(self.APPEND_READY_GROUP_SIZE, max_pending_append_requests)
        self._append_queue_high_watermark = 0
        self._append_queue_overflows = 0
        self._append_flushing = False
        self._last_durable_append_at: float | None = None
        self._append_thread: Thread | None = None
        self._append_watchdog_thread: Thread | None = None
        self._append_watchdog_deadline_ns: int | None = None
        self._append_batch_wait_seconds = float(append_batch_wait_seconds)
        self._append_pressure_active = False
        self._append_pressure_fast_groups = 0
        self._append_ack_timeout_seconds = float(append_ack_timeout_seconds)
        self._last_spool_snapshot = self.spool.snapshot()
        self._closing = False
        self._thread: Thread | None = None
        self._closed = False
        self._failed_error: str | None = None
        self._identity_coordinator = identity_coordinator
        self._identity_source = "shared-index-receive-identity"
        self._identity_timeframe = "tick"
        # These are deduplication identities, not journal-arrival cursors.
        # Only the single append worker consumes a block already committed to
        # the FULL-sync allocator. Unused IDs are intentionally never returned
        # to that allocator, including on crash, close, or a new spool owner.
        self._identity_block_size = receive_identity_block_size
        self._identity_refill = Lock()
        self._identity_prefetch_thread: Thread | None = None
        self._identity_standby = ()
        self._identity_next = 0
        self._identity_end = 0
        try:
            if _startup_progress is not None:
                _startup_progress("VALIDATE_SPOOL_CHECKPOINT")
            self._cursor = self._load_checkpoint()
        except BaseException:
            self.spool.close()
            raise
        self._checkpoint_cursor = self._cursor
        self._checkpoint_interval_seconds = float(checkpoint_interval_seconds)
        self._checkpoint_max_frames = checkpoint_max_frames
        self._checkpoint_dirty_frames = 0
        self._checkpoint_dirty_since: float | None = None
        self._append_ack_samples_ns: deque[int] = deque(maxlen=512)
        self._append_fsync_samples_ns: deque[int] = deque(maxlen=512)
        self._sqlite_commit_samples_ns: deque[int] = deque(maxlen=512)
        self._wal_checkpoint_samples_ns: deque[int] = deque(maxlen=128)
        self._metrics = {
            "spool_appended": 0, "spool_append_batches": 0, "max_spool_append_batch_size": 0,
            "sqlite_committed": 0, "sqlite_duplicates": 0,
            "batches": 0, "max_batch_size": 0, "checkpoint_offset": self._cursor,
            "checkpoint_writes": 0, "checkpoint_append_pressure_deferrals": 0, "recorder_errors": 0,
            "checkpoint_independent_started": 0, "checkpoint_independent_overlap_frames": 0,
            "checkpoint_independent_bound_waits": 0,
            "spool_compactions": 0, "spool_bytes_reclaimed": 0, "spool_capacity_rejections": 0,
            "spool_compaction_pressure_deferrals": 0,
            "legacy_compaction_count": 0, "legacy_compaction_deferred_count": 0,
            "legacy_compaction_error_count": 0,
            "legacy_compaction_total_ns": 0, "legacy_compaction_max_ns": 0,
            "legacy_compaction_cpu_total_ns": 0, "legacy_compaction_cpu_max_ns": 0,
            "spool_segment_reclaims": 0, "spool_maintenance_total_ns": 0, "spool_maintenance_max_ns": 0,
            "record_serialize_count": 0, "record_serialize_total_ns": 0, "record_serialize_max_ns": 0,
            "exclusive_identity_reservation_count": 0, "exclusive_identity_reservation_total_ns": 0,
            "exclusive_identity_reservation_max_ns": 0,
            "append_ack_count": 0, "append_ack_total_ns": 0, "append_ack_max_ns": 0,
            "append_pressure_collection_batches": 0, "append_pressure_collection_records": 0,
            "append_ack_timeout_count": 0, "append_late_durable_count": 0,
            "append_cancelled_before_write_count": 0,
            "append_queue_wait_total_ns": 0, "append_queue_wait_max_ns": 0,
            "identity_reservation_count": 0, "identity_reservation_total_ns": 0,
            "identity_reservation_max_ns": 0,
            "identity_reserved_ids": 0, "identity_consumed_ids": 0,
            "identity_abandoned_ids": 0, "identity_cached_groups": 0,
            "identity_prefetch_started": 0, "identity_prefetch_errors": 0,
            "replay_frames_read": 0, "replay_pages_read": 0,
            "replay_read_total_ns": 0, "replay_read_max_ns": 0,
            "replay_read_cpu_total_ns": 0, "replay_read_cpu_max_ns": 0,
            "commit_coalesced_batches": 0, "commit_coalesced_frames": 0,
            "commit_active_collection_batches": 0,
            "commit_pressure_collection_batches": 0,
            "commit_pressure_collection_frames": 0,
            "commit_backlog_expanded_batches": 0, "commit_backlog_extra_frames": 0,
            "commit_storage_pressure_expanded_batches": 0,
            "commit_storage_pressure_extra_frames": 0,
            "commit_ready_backlog_expanded_batches": 0,
            "commit_ready_backlog_extra_frames": 0,
            "storage_pressure_slow_append_count": 0,
            "storage_pressure_slow_commit_count": 0,
            "storage_pressure_slow_checkpoint_count": 0,
            "storage_pressure_slow_wal_checkpoint_count": 0,
            "wal_checkpoint_cursor_overlap_deferrals": 0,
            "commit_empty_tail_read_skips": 0,
            "commit_collection_target_ready_count": 0,
            "commit_collection_new_pressure_exit_count": 0,
            "sqlite_commit_total_ns": 0, "sqlite_commit_max_ns": 0,
            "historical_materialization_count": 0,
            "historical_materialization_ingress_timestamp_count": 0,
            "historical_materialization_over_budget_count": 0,
            "historical_materialization_clock_invalid_count": 0,
            "historical_materialization_max_ns": 0,
            "sqlite_commit_cpu_total_ns": 0, "sqlite_commit_cpu_max_ns": 0,
            "checkpoint_sync_total_ns": 0, "checkpoint_sync_max_ns": 0,
            "checkpoint_sync_cpu_total_ns": 0, "checkpoint_sync_cpu_max_ns": 0,
            "append_fsync_count": 0, "append_fsync_total_ns": 0, "append_fsync_max_ns": 0,
            "wal_checkpoint_count": 0, "wal_checkpoint_deferred_count": 0,
            "wal_checkpoint_partial_count": 0, "wal_checkpoint_error_count": 0,
            "wal_checkpoint_last_log_frames": 0, "wal_checkpoint_last_completed_frames": 0,
            "commit_ingress_age_collection_shortened": 0,
            "commit_late_ingress_recovery_batches": 0,
            "commit_late_ingress_recovery_frames": 0,
            "wal_checkpoint_total_ns": 0, "wal_checkpoint_max_ns": 0,
            "wal_checkpoint_last_ns": 0,
        }
        try:
            # Force cursor/frame-boundary validation before this recorder can accept.
            iterator = self.spool.replay(after_offset=self._cursor)
            try:
                next(iterator, None)
            finally:
                iterator.close()
            if self._identity_coordinator is not None:
                # Include every still-spooled frame, not just the uncheckpointed
                # suffix: compaction and checkpoint resets must not lower the seed.
                if _startup_progress is not None:
                    _startup_progress("SEED_RECEIVE_ALLOCATOR")
                if segmented_spool:
                    for _offset, payload in self.spool.replay(after_offset=self.spool.start_offset):
                        inspect_recovered_identity(payload)
                self._identity_coordinator.ensure_at_least(
                    source=self._identity_source,
                    timeframe=self._identity_timeframe,
                    minimum=maximum_identity,
                )
        except BaseException:
            self.spool.close()
            raise

    def _load_checkpoint(self) -> int:
        try:
            raw = self.checkpoint_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return 0
        try:
            value = json.loads(raw)
            if not isinstance(value, dict) or set(value) != {"version", "offset"}:
                raise ValueError("invalid checkpoint schema")
            version = value["version"]
            if isinstance(version, bool) or not isinstance(version, int) or version != 1:
                raise ValueError("unsupported checkpoint version")
            offset = value["offset"]
            if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
                raise ValueError("invalid checkpoint offset")
            return offset
        except Exception as exc:
            raise SpoolRecorderError("spool checkpoint is corrupt") from exc

    def _save_checkpoint(self, offset: int) -> None:
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError("checkpoint offset must be a non-negative integer")
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.checkpoint_path.with_name(
            self.checkpoint_path.name + f".{os.getpid()}.tmp"
        )
        data = json.dumps({"version": 1, "offset": offset}, sort_keys=True).encode("utf-8")
        fd = os.open(temporary, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
        try:
            view = memoryview(data)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("checkpoint write made no forward progress")
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(temporary, self.checkpoint_path)
        directory_fd = os.open(
            self.checkpoint_path.parent,
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
        )
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    def _persist_checkpoint(self, offset: int) -> None:
        """Only the recorder thread publishes a confirmed recovery watermark."""
        started, cpu_started = monotonic_ns(), thread_time_ns()
        self._save_checkpoint(offset)
        elapsed = max(0, monotonic_ns() - started)
        cpu_elapsed = max(0, thread_time_ns() - cpu_started)
        with self._lock:
            self._checkpoint_cursor = offset
            self._checkpoint_dirty_frames = 0
            self._checkpoint_dirty_since = None
            self._record_checkpoint_metrics_locked(offset, elapsed, cpu_elapsed)

    def _record_checkpoint_metrics_locked(self, offset, elapsed, cpu_elapsed):
        self._metrics["checkpoint_offset"] = offset
        self._metrics["checkpoint_writes"] += 1
        self._metrics["checkpoint_sync_cpu_total_ns"] += cpu_elapsed
        self._metrics["checkpoint_sync_cpu_max_ns"] = max(
            self._metrics["checkpoint_sync_cpu_max_ns"], cpu_elapsed)
        self._metrics["checkpoint_sync_total_ns"] += elapsed
        self._metrics["checkpoint_sync_max_ns"] = max(
            self._metrics["checkpoint_sync_max_ns"], elapsed)
        self._observe_storage_pressure_locked(elapsed, phase="checkpoint")

    def _start_independent_checkpoint_locked(self, offset):
        """One writer, one confirmed SQLite prefix, no speculative reclaim."""
        assert not self._checkpoint_claimed_frames
        claimed = self._checkpoint_dirty_frames
        assert claimed > 0
        self._checkpoint_claimed_frames = claimed
        self._checkpoint_following_since = None
        worker = Thread(target=self._run_independent_checkpoint,
                        args=(offset, claimed), name="shared-index-spool-checkpoint", daemon=True)
        self._checkpoint_thread = worker
        try:
            worker.start()
        except BaseException:
            self._checkpoint_claimed_frames = 0
            self._checkpoint_thread = None
            raise
        self._metrics["checkpoint_independent_started"] += 1

    def _run_independent_checkpoint(self, offset, claimed):
        started, cpu_started = monotonic_ns(), thread_time_ns()
        try:
            self._save_checkpoint(offset)
        except BaseException as exc:
            # Never publish the in-flight cursor or reclaim its frames after
            # an uncertain rename/fsync. Preserve the normal recorder fence.
            with self._append_condition:
                self._checkpoint_worker_error = f"{type(exc).__name__}: {exc}"[:300]
                self._failed_error = self._checkpoint_worker_error
                self._metrics["recorder_errors"] += 1
                self._checkpoint_claimed_frames = 0
                self._append_condition.notify_all()
        else:
            elapsed = max(0, monotonic_ns() - started)
            cpu_elapsed = max(0, thread_time_ns() - cpu_started)
            with self._lock:
                self._checkpoint_cursor = offset
                self._checkpoint_dirty_frames -= claimed
                self._checkpoint_dirty_since = self._checkpoint_following_since
                self._checkpoint_claimed_frames = 0
                self._checkpoint_following_since = None
                self._record_checkpoint_metrics_locked(offset, elapsed, cpu_elapsed)
        finally:
            self._wake.set()

    def _join_independent_checkpoint(self):
        # Only the materializer calls this (outside its condition).
        worker = getattr(self, "_checkpoint_thread", None)
        if worker is not None:
            worker.join()
        error = getattr(self, "_checkpoint_worker_error", None)
        if error is not None:
            raise SpoolRecorderError(error)

    def _append_recently_active_locked(self) -> bool:
        """Do not mistake a brief inter-group gap for idle durable ingress."""
        if self._append_pending or self._append_in_flight or self._append_flushing:
            return True
        last = self._last_durable_append_at
        return last is not None and 0 <= monotonic() - last < self.CHECKPOINT_APPEND_YIELD_SECONDS

    def _observe_storage_pressure_locked(self, elapsed_ns: int, *, phase: str) -> None:
        # Record only completed I/O observations; do not make an optimistic
        # prediction about the next fsync or alter any durable ACK boundary.
        threshold = self.APPEND_PRESSURE_ENTER_NS if phase == "append" else self.COMMIT_PRESSURE_ENTER_NS
        if elapsed_ns >= threshold:
            now = monotonic()
            self._last_storage_pressure_at = now
            self._metrics[f"storage_pressure_slow_{phase}_count"] += 1
            if phase in ("commit", "checkpoint", "wal_checkpoint") or (
                    phase == "append" and elapsed_ns > self.HISTORICAL_MATERIALIZATION_BUDGET_NS // 2):
                previous = getattr(self, "_recent_historical_stall", None)
                if (previous is None or now - previous[0] > self.COMMIT_PRESSURE_WINDOW_SECONDS
                        or elapsed_ns >= previous[1]):
                    self._recent_historical_stall = (now, elapsed_ns)

    def _storage_pressure_recent_locked(self) -> bool:
        last = self._last_storage_pressure_at
        return last is not None and 0 <= monotonic() - last <= self.COMMIT_PRESSURE_WINDOW_SECONDS

    def _durable_backlog_locked(self) -> int:
        """Conservative scheduling hint; spool and cursor remain authoritative."""
        metrics = self._metrics
        return max(0, metrics["spool_appended"] - metrics["historical_materialization_count"])

    def _effective_commit_limit_locked(self) -> int:
        """Amortize FULL-sync ledger and shard transactions on durable backlog.

        Only the default worker with coalesced checkpoints adapts. The
        previous successfully committed full batch or recently observed slow
        I/O is evidence to drain the existing durable prefix more efficiently.
        A partial prior batch must not hide an arriving backlog after a slow
        append or SQLite transaction. The default pressured worker may finish
        one bounded transaction across the checkpoint trigger; non-default
        checkpoint limits remain strict.
        """
        if (self._batch_size != self.DEFAULT_COMMIT_BATCH_SIZE
                or self._checkpoint_interval_seconds <= 0):
            return self._batch_size
        remaining = max(1, self._checkpoint_max_frames - self._checkpoint_dirty_frames)
        pressure = (self._batch_wait_seconds == self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
                    and self._storage_pressure_recent_locked())
        backlog = (self._durable_backlog_locked()
                   if getattr(self, "_independent_checkpoint", False) else 0)
        target = (self.BACKLOG_COMMIT_BATCH_SIZE
                  if self._previous_commit_full or pressure or backlog >= self.BACKLOG_COMMIT_BATCH_SIZE
                  else self._batch_size)
        # A slow completed I/O can leave a large already-fsynced backlog at
        # ANY point in the interval. Drain the whole remaining ready prefix
        # instead of paying another sequence-ledger + SQLite FULL-sync
        # transaction merely because a few rows were already committed.
        # The checkpoint watermark is a recovery cursor, not the source of
        # durability: SQLite FULL-sync and the original spool frames already
        # protect every observation. Under measured production pressure, do
        # not split an available batch into a tiny transaction + checkpoint
        # + another transaction. Flush the cursor immediately after crossing
        # the trigger. At most 511 old dirty frames plus 512 new frames can
        # need idempotent recovery; no extra collection wait is needed.
        if ((pressure or backlog >= self.DEFAULT_CHECKPOINT_MAX_FRAMES)
                and self._checkpoint_interval_seconds == self.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
                and self._checkpoint_max_frames == self.DEFAULT_CHECKPOINT_MAX_FRAMES
                and 0 <= self._checkpoint_dirty_frames < self._checkpoint_max_frames):
            return self.DEFAULT_CHECKPOINT_MAX_FRAMES
        return min(target, remaining)

    def _commit_limit_while_checkpoint_locked(self) -> int:
        # The independent cursor writer can be inside a slow fsync. Do not
        # compound its pressure with multiple small FULL-sync transactions
        # when a large, already durable prefix is waiting. Preserve exactly
        # the existing 1023-frame production recovery debt bound and the
        # configured bound for other profiles.
        remaining = max(0, 2 * self._checkpoint_max_frames - 1 - self._checkpoint_dirty_frames)
        backlog = (self._durable_backlog_locked()
                   if getattr(self, "_independent_checkpoint", False) else 0)
        target = (self.BACKLOG_COMMIT_BATCH_SIZE
                  if ((self._previous_commit_full or backlog >= self.BACKLOG_COMMIT_BATCH_SIZE)
                      and self._batch_size == self.DEFAULT_COMMIT_BATCH_SIZE
                      and self._checkpoint_interval_seconds > 0)
                  else self._batch_size)
        if (self._independent_checkpoint
                and self._batch_size == self.DEFAULT_COMMIT_BATCH_SIZE
                and self._batch_wait_seconds == self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
                and (self._storage_pressure_recent_locked()
                     or backlog >= self._checkpoint_max_frames)):
            target = self._checkpoint_max_frames
        return min(target, remaining)

    def _effective_commit_wait_locked(self) -> float:
        # Background journal collection only. The spool has already been
        # fsynced, and live callbacks do not wait for this SQLite transaction.
        # Keep caller-specified non-default windows and the frame cap intact.
        if (self._batch_size == self.DEFAULT_COMMIT_BATCH_SIZE
                and self._batch_wait_seconds == self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
                and self._append_recently_active_locked()):
            # Do not postpone the first SQLite visibility of a new
            # checkpoint interval. During active, already durable backlog,
            # amortize FULL-sync transactions but leave the pre-existing
            # checkpoint deadline and frame watermark unchanged.
            if (self._checkpoint_interval_seconds > 0
                    and self._checkpoint_dirty_since is not None
                    and self._storage_pressure_recent_locked()):
                if self._checkpoint_dirty_frames >= self._checkpoint_max_frames:
                    return 0.
                remaining = max(0., self._checkpoint_dirty_since
                                + self._checkpoint_interval_seconds - monotonic())
                return min(self.PRESSURED_COMMIT_BATCH_WAIT_SECONDS, remaining)
            return self.ACTIVE_COMMIT_BATCH_WAIT_SECONDS
        return self._batch_wait_seconds

    def _collection_target_locked(self, batch_limit: int) -> int:
        """Amortize two FULL-sync SQL transactions on a young durable prefix.

        Only the default pressured policy may collect toward the existing
        backlog target. The pre-existing age/deadline limit still controls
        *time* spent gathering and the bounded transaction limit controls size.
        """
        target = self._batch_size
        if (batch_limit > target
                and self._batch_wait_seconds == self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
                and self._checkpoint_interval_seconds == self.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
                and self._checkpoint_max_frames == self.DEFAULT_CHECKPOINT_MAX_FRAMES
                and self._checkpoint_dirty_since is not None
                and self._storage_pressure_recent_locked()):
            target = self.BACKLOG_COMMIT_BATCH_SIZE
        return min(batch_limit, target)

    def _checkpoint_due_at_locked(self) -> float | None:
        """Bound time-only checkpoint deferral during active durable admission."""
        dirty_since = self._checkpoint_dirty_since
        if getattr(self, "_checkpoint_claimed_frames", 0) or dirty_since is None:
            return None
        if self._checkpoint_dirty_frames >= self._checkpoint_max_frames:
            return dirty_since
        interval = self._checkpoint_interval_seconds
        nominal = dirty_since + interval
        if (interval > 0 and not self._stop.is_set() and
                self._append_recently_active_locked()):
            return nominal + min(interval, self.CHECKPOINT_APPEND_YIELD_SECONDS)
        return nominal

    def _flush_checkpoint_if_due(self, *, force: bool = False) -> None:
        independent = getattr(self, "_independent_checkpoint", False)
        if independent and force:
            self._join_independent_checkpoint()
        with self._lock:
            if independent and self._checkpoint_worker_error is not None:
                raise SpoolRecorderError(self._checkpoint_worker_error)
            deadline = self._checkpoint_due_at_locked()
            offset = self._cursor
            now = monotonic()
            due = deadline is not None and (force or now >= deadline)
            if (deadline is not None and not due and
                    now >= self._checkpoint_dirty_since + self._checkpoint_interval_seconds):
                self._metrics["checkpoint_append_pressure_deferrals"] += 1
            if due and independent and not force:
                self._start_independent_checkpoint_locked(offset)
                return
        if due:
            self._persist_checkpoint(offset)

    @staticmethod
    def _record(payload: dict[str, Any]) -> MarketDataRecord:
        data = payload.get("record")
        if not isinstance(data, dict):
            raise ValueError("spool frame has no canonical record")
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
            ltp=data.get("ltp"), bid=data.get("bid"), ask=data.get("ask"),
            bid_qty=data.get("bid_qty"), ask_qty=data.get("ask_qty"),
            volume=data.get("volume"), oi=data.get("oi"),
            open=data.get("open"), high=data.get("high"), low=data.get("low"),
            close=data.get("close"), underlying=data.get("underlying"),
            expiry=data.get("expiry"), expiry_type=data.get("expiry_type"),
            strike=data.get("strike"),
            option_type=option, lot_size=data.get("lot_size"),
            tick_size=data.get("tick_size"),
            payload=data.get("payload") or {},
            received_at_wall_ns=data.get("received_at_wall_ns"),
        )

    def append(self, record: MarketDataRecord) -> int:
        """Durably append one callback; ACK follows the group fsync."""
        return self.append_records((record,))[0]

    def append_records(self, records: tuple[MarketDataRecord, ...]) -> tuple[int, ...]:
        """Submit a bounded ordered group and wait for durable ACKs.

        The dedicated process IPC owner uses this method for already-coalesced
        groups. It shares the same writer, timeout fence and queue capacity as
        single-record callers. No caller can publish before fsync.
        """
        if not 1 <= len(records) <= 64:
            raise ValueError("durable append group must contain 1..64 records")
        if self._exclusive_append:
            return self._append_exclusive(records)
        requests, ack_started_ns, deadline_ns = self._enqueue_append_records(records)
        for request in requests:
            if not request["event"].wait(max(0, (deadline_ns - monotonic_ns()) / 1e9)):
                with self._append_condition:
                    if not request["terminal"]:
                        self._fence_append_deadline_locked()
        with self._append_condition:
            self._record_append_ack_locked(len(requests), ack_started_ns)
        for request in requests:
            if request["error"] is not None:
                raise request["error"]
        return tuple(int(request["offset"]) for request in requests)

    def submit_records(self, records: tuple[MarketDataRecord, ...]) -> AdmissionTicket:
        """Enqueue once; one terminal receipt for the entire ordered group.

        The existing writer exclusively owns append/fsync. No lane worker
        waits on disk; a single deadline watchdog fences a blocked syscall.
        """
        if not 1 <= len(records) <= 64:
            raise ValueError("durable append group must contain 1..64 records")
        if self._exclusive_append:
            raise RuntimeError("exclusive writer requires its parent IPC receipt owner")
        ticket = AdmissionTicket()
        self._enqueue_append_records(records, ticket=ticket)
        return ticket

    def _enqueue_append_records(self, records: tuple[MarketDataRecord, ...], *,
                                ticket: AdmissionTicket | None = None) -> tuple[list[dict[str, Any]], int, int]:
        # A group must remain indivisible at the physical fsync boundary.
        group = ({"ticket": ticket, "count": len(records), "remaining": len(records),
                  "terminal": False, "started_ns": 0} if ticket is not None else None)
        requests = []
        serialize_count = serialize_total = serialize_max = 0
        try:
            for record in records:
                started_ns = monotonic_ns()
                try:
                    record_payload = record.as_dict()
                finally:
                    elapsed = max(0, monotonic_ns() - started_ns)
                    serialize_count += 1
                    serialize_total += elapsed
                    serialize_max = max(serialize_max, elapsed)
                requests.append({
                    "record_payload": record_payload,
                    "delayed_option": OPTIONS_BACKLOG.get() and record.instrument_type == InstrumentType.OPTION,
                    "event": Event() if group is None else None,
                    "terminal": False,
                    "group": group,
                    "offset": None,
                    "error": None,
                    "enqueued_at_monotonic_ns": 0,
                })
        except BaseException:
            with self._append_condition:
                self._record_serialize_metrics_locked(serialize_count, serialize_total, serialize_max)
            raise
        ack_started_ns = monotonic_ns()
        deadline_ns = ack_started_ns + int(self._append_ack_timeout_seconds * 1_000_000_000)
        if group is not None:
            group["started_ns"] = ack_started_ns
        for request in requests:
            request["enqueued_at_monotonic_ns"] = ack_started_ns
            request["deadline_ns"] = deadline_ns
        with self._append_condition:
            self._record_serialize_metrics_locked(serialize_count, serialize_total, serialize_max)
            if deadline_ns <= monotonic_ns():
                # Do not admit an expired request that never reached the queue.
                raise SpoolRecorderError("durable spool acknowledgement deadline exceeded before enqueue")
            if self._closed or self._closing:
                raise RuntimeError("spool recorder is closing or closed")
            if self._failed_error is not None:
                raise SpoolRecorderError(
                    f"spool recorder failed: {self._failed_error}"
                )
            outstanding = len(self._append_pending) + self._append_in_flight
            if outstanding + len(requests) > self._append_queue_capacity:
                self._append_queue_overflows += len(requests)
                raise SpoolRecorderError(
                    "spool append queue is full; callback admission rejected"
                )
            if group is not None:
                self._ensure_append_watchdog_locked()
            previous_pending = len(self._append_pending)
            self._append_pending.extend(requests)
            self._append_queue_high_watermark = max(
                self._append_queue_high_watermark,
                len(self._append_pending) + self._append_in_flight,
            )
            try:
                self._ensure_append_worker_locked()
            except Exception as exc:
                for request in requests:
                    self._append_pending.remove(request)
                self._settle_append_requests_locked(requests, error=exc)
                self._append_condition.notify_all()
                raise
            # The sole collector waits for work or its oldest request's
            # fixed deadline. Subthreshold arrivals cannot change that deadline.
            pressure = self._embedded_collection_pressured_locked()
            target = self._effective_append_target_locked(pressure)
            first_delayed = (pressure and any(r["delayed_option"] for r in requests)
                             and not any(self._append_pending[i]["delayed_option"] for i in range(previous_pending)))
            wake_watchdog = (group is not None and (self._append_watchdog_deadline_ns is None
                             or deadline_ns < self._append_watchdog_deadline_ns))
            if (wake_watchdog or first_delayed
                    or _append_collector_needs_wake(previous_pending, len(self._append_pending), target)
                    or (self._append_batch_wait_seconds == self.DEFAULT_APPEND_BATCH_WAIT_SECONDS
                        and _embedded_append_ready(self._append_pending, target, pressured=pressure))):
                self._append_condition.notify_all()

        return requests, ack_started_ns, deadline_ns

    def _record_append_ack_locked(self, count: int, started_ns: int) -> None:
        duration = max(0, monotonic_ns() - started_ns)
        self._metrics["append_ack_count"] += count
        self._metrics["append_ack_total_ns"] += duration * count
        self._metrics["append_ack_max_ns"] = max(self._metrics["append_ack_max_ns"], duration)
        self._append_ack_samples_ns.append(duration)

    def _settle_append_requests_locked(self, requests, *, error=None) -> None:
        wakeups = []
        for item in requests:
            if item["terminal"]:
                continue
            item["terminal"] = True
            if item["error"] is None:
                item["error"] = error
            group = item["group"]
            if group is None:
                item["event"].set()
                continue
            group["remaining"] -= 1
            if not group["terminal"] and (item["error"] is not None or not group["remaining"]):
                group["terminal"] = True
                self._record_append_ack_locked(group["count"], group["started_ns"])
                wakeup = group["ticket"]._settle(item["error"])
                if wakeup is not None:
                    wakeups.append(wakeup)
        # Only lane-scheduler notifications run here, never state handlers.
        # The scheduler never calls the recorder while holding its queue lock.
        notify_admission_wakeups(wakeups)

    def _ensure_append_watchdog_locked(self) -> None:
        if self._append_watchdog_thread is not None and self._append_watchdog_thread.is_alive():
            return
        worker = Thread(target=self._run_append_watchdog,
                        name="shared-index-embedded-receipt-deadline", daemon=True)
        self._append_watchdog_thread = worker
        try:
            worker.start()
        except Exception:
            self._append_watchdog_thread = None
            raise

    def _run_append_watchdog(self) -> None:
        # Condition-driven, no periodic polling and no disk access. A timeout
        # must settle even if the sole writer is blocked in identity I/O/fsync.
        with self._append_condition:
            while True:
                outstanding = self._append_active_requests + self._append_pending
                deadlines = [item["deadline_ns"] for item in outstanding
                             if item["group"] is not None and not item["terminal"]]
                if deadlines:
                    self._append_watchdog_deadline_ns = min(deadlines)
                    remaining = (self._append_watchdog_deadline_ns - monotonic_ns()) / 1e9
                    if self._failed_error is not None or remaining <= 0:
                        self._fence_append_deadline_locked()
                        continue
                    self._append_condition.wait(remaining)
                else:
                    self._append_watchdog_deadline_ns = None
                    if self._closing and not outstanding:
                        return
                    self._append_condition.wait()

    def _record_serialize_metrics_locked(self, count: int, total: int, maximum: int) -> None:
        self._metrics["record_serialize_count"] += count
        self._metrics["record_serialize_total_ns"] += total
        self._metrics["record_serialize_max_ns"] = max(self._metrics["record_serialize_max_ns"], maximum)

    def _fence_append_deadline_locked(self) -> None:
        """One latched timeout; all unsettled requests are denied live ACK."""
        if self._failed_error is None:
            self._failed_error = "durable spool acknowledgement deadline exceeded; writer fenced"
            self._metrics["append_ack_timeout_count"] += 1
            self._metrics["recorder_errors"] += 1
        error = SpoolRecorderError(self._failed_error)
        self._settle_append_requests_locked(self._append_active_requests, error=error)
        self._reject_pending_locked()
        self._append_condition.notify_all()
        self._wake.set()

    def _append_exclusive(self, records: tuple[MarketDataRecord, ...]) -> tuple[int, ...]:
        """Single IPC child owner: no second queue, thread or per-record Event.

        Only the serial private child command loop enables this mode. The
        independent parent receipt watchdog still fences a blocked syscall.
        Concurrent callers are rejected, never interleaved or queued here.
        """
        count = len(records)
        started = monotonic_ns()
        with self._append_condition:
            if self._closed or self._closing:
                raise RuntimeError("spool recorder is closing or closed")
            if self._failed_error is not None:
                raise SpoolRecorderError(self._failed_error)
            if self._append_in_flight or self._append_pending or self._append_flushing:
                raise SpoolRecorderError("exclusive spool append already in flight")
            if count > self._append_queue_capacity:
                self._append_queue_overflows += count
                raise SpoolRecorderError("spool append queue is full; callback admission rejected")
            self._append_in_flight = count
            self._append_flushing = True
            self._direct_started_ns = started
            self._append_queue_high_watermark = max(self._append_queue_high_watermark, count)
        serialize_count = serialize_total = serialize_max = 0
        append_duration = 0
        append_attempted = False
        durable = False
        error = None
        offsets = ()
        try:
            # Measure the complete serial group once. Per-record clock calls
            # were on the 2,000-tick/s ACK critical path, although the group
            # is already bounded to 64 records. Keep the per-record count and
            # total; the max is a conservative upper bound for any one record.
            serialize_started_ns = monotonic_ns()
            serialized = [record.as_dict() for record in records]
            serialize_total = max(0, monotonic_ns() - serialize_started_ns)
            serialize_count = count
            serialize_max = serialize_total
            identity_started_ns = monotonic_ns()
            try:
                identities = self._reserve_receive_identities(count)
            finally:
                identity_elapsed_ns = monotonic_ns() - identity_started_ns
                with self._append_condition:
                    self._metrics["exclusive_identity_reservation_count"] += 1
                    self._metrics["exclusive_identity_reservation_total_ns"] += identity_elapsed_ns
                    self._metrics["exclusive_identity_reservation_max_ns"] = max(
                        self._metrics["exclusive_identity_reservation_max_ns"], identity_elapsed_ns)
            now_wall_ns = time_ns()
            payloads = [
                {
                    "receive_identity_ns": identity,
                    "received_at_ns": now_wall_ns,
                    "record": row,
                }
                for row, identity in zip(serialized, identities)
            ]
            with self._append_condition:
                if self._failed_error is not None:
                    raise SpoolRecorderError(self._failed_error)
                if monotonic_ns() - started >= self._append_ack_timeout_seconds * 1e9:
                    self._metrics["append_ack_timeout_count"] += 1
                    self._metrics["append_cancelled_before_write_count"] += count
                    raise SpoolRecorderError("exclusive append ACK deadline exceeded before write")
            phase = monotonic_ns()
            append_attempted = True
            try:
                offsets = self.spool.append_many(payloads)
                if len(offsets) != count:
                    raise RuntimeError("durable spool returned incomplete append offsets")
                durable = True
            finally:
                append_duration = monotonic_ns() - phase
        except BaseException as exc:
            error = exc
        with self._append_condition:
            self._metrics["record_serialize_count"] += serialize_count
            self._metrics["record_serialize_total_ns"] += serialize_total
            self._metrics["record_serialize_max_ns"] = max(self._metrics["record_serialize_max_ns"], serialize_max)
            duration = monotonic_ns() - started
            self._metrics["append_ack_count"] += count
            self._metrics["append_ack_total_ns"] += duration * count
            self._metrics["append_ack_max_ns"] = max(self._metrics["append_ack_max_ns"], duration)
            self._append_ack_samples_ns.append(duration)
            if append_attempted:
                self._metrics["append_fsync_count"] += 1
                self._metrics["append_fsync_total_ns"] += append_duration
                self._metrics["append_fsync_max_ns"] = max(self._metrics["append_fsync_max_ns"], append_duration)
                self._append_fsync_samples_ns.append(append_duration)
            if durable:
                self._observe_storage_pressure_locked(append_duration, phase="append")
                self._last_durable_append_at = monotonic()
                self._metrics["spool_appended"] += count
                self._metrics["spool_append_batches"] += 1
                self._metrics["max_spool_append_batch_size"] = max(self._metrics["max_spool_append_batch_size"], count)
                if duration >= self._append_ack_timeout_seconds * 1e9:
                    error = SpoolRecorderError("exclusive append ACK deadline exceeded")
                    self._metrics["append_ack_timeout_count"] += 1
                elif self._failed_error is not None:
                    error = SpoolRecorderError(self._failed_error)
                if error is not None:
                    self._metrics["append_late_durable_count"] += count
            if error is not None:
                if isinstance(error, SpoolFullError):
                    self._metrics["spool_capacity_rejections"] += count
                else:
                    self._failed_error = f"{type(error).__name__}: {error}"[:300]
                    self._metrics["recorder_errors"] += 1
            self._append_in_flight = 0
            self._append_flushing = False
            self._direct_started_ns = 0
            self._append_condition.notify_all()
        self._wake.set()
        if error is not None:
            if isinstance(error, SpoolFullError):
                raise SpoolBackpressureError(f"exclusive spool append failed: {error}") from error
            raise SpoolRecorderError(f"exclusive spool append failed: {error}") from error
        return offsets

    def _ensure_append_worker_locked(self) -> None:
        """Start the single spool fsync worker while the append condition is held."""
        worker = self._append_thread
        if worker is not None and worker.is_alive():
            return
        if self._closing or self._closed:
            raise RuntimeError("spool recorder is closing or closed")
        worker = Thread(
            target=self._run_append_worker,
            name="shared-index-spool-append",
            daemon=True,
        )
        self._append_thread = worker
        try:
            worker.start()
        except Exception:
            self._append_thread = None
            raise

    def _run_append_worker(self) -> None:
        """Own all spool serialization and fsync work outside feed partition workers."""
        while True:
            with self._append_condition:
                while not self._append_pending and not self._closing:
                    self._append_condition.wait()
                if self._closing and not self._append_pending:
                    return
                if self._append_flushing:
                    self._append_condition.wait()
                    continue
                self._append_flushing = True
            try:
                self._flush_append_groups()
            except BaseException as exc:
                # An unexpected failure outside the normal append_many error
                # path must not kill the writer while callers wait forever.
                error = SpoolRecorderError(
                    f"spool append worker failed: {type(exc).__name__}: {exc}"
                )
                with self._append_condition:
                    failed = self._append_active_requests + self._append_pending
                    self._append_active_requests = []
                    self._append_pending.clear()
                    self._append_in_flight = 0
                    self._append_flushing = False
                    self._failed_error = str(error)[:300]
                    self._metrics["recorder_errors"] += 1
                    # Retire ownership before waking callers. The old worker
                    # performs no further work after releasing this condition;
                    # a rapid recovery must not enqueue on a dying worker.
                    self._append_thread = None
                    self._settle_append_requests_locked(failed, error=error)
                    self._append_condition.notify_all()
                    # A clean, caught-up recorder no longer polls. Wake it
                    # explicitly so it observes the newly latched writer fault.
                    self._wake.set()
                return

    def _reserve_receive_identities(self, count: int) -> tuple[int, ...]:
        """Consume a bounded block of previously durably reserved identities.

        The ledger watermark is committed before any cached ID is used. A
        process crash may leave unused receive-ID gaps, never reusable IDs.
        Actual journal arrival sequences are still reserved and committed in
        order by the separate SQLite recorder path.
        """
        coordinator = self._identity_coordinator
        if coordinator is None:
            # Compatibility for standalone recorder users without an allocator.
            previous_identity = 0
            return tuple(
                (previous_identity := max(time_ns(), previous_identity + 1))
                for _ in range(count)
            )
        with self._append_condition:
            available = self._identity_end - self._identity_next
            if available >= count:
                first = self._identity_next
                self._identity_next += count
                self._metrics["identity_consumed_ids"] += count
                self._metrics["identity_cached_groups"] += 1
                return tuple(range(first, first + count))
        # Only cache misses serialize with the background reservation.
        # Cache hits above can proceed throughout the ledger transaction.
        with self._identity_refill:
            with self._lock:
                reserved = self._identity_standby
                self._identity_standby = ()
            if not reserved:
                reserved = self._reserve_block(max(count, self._identity_block_size))
            with self._lock:
                self._metrics["identity_abandoned_ids"] += available
                self._metrics["identity_consumed_ids"] += count
                self._identity_next = reserved[0] + count
                self._identity_end = reserved[-1] + 1
            return reserved[:count]

    def _schedule_receive_prefetch(self) -> None:
        """Single-flight durable refill, never execute ledger I/O on SQL worker."""
        with self._lock:
            if (self._identity_coordinator is None or self._stop.is_set()
                    or self._closing or self._failed_error or self._identity_standby
                    or self._identity_block_size != self.RECEIVE_IDENTITY_BLOCK_SIZE
                    or self._checkpoint_interval_seconds != self.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
                    or not self._identity_end
                    or self._identity_end - self._identity_next > self._identity_block_size // 4
                    or (self._identity_prefetch_thread is not None
                        and self._identity_prefetch_thread.is_alive())):
                return
            worker = Thread(target=self._run_receive_prefetch,
                            name="shared-index-receive-id-prefetch", daemon=True)
            self._identity_prefetch_thread = worker
            try:
                worker.start()
            except Exception:
                self._identity_prefetch_thread = None
                # The enclosing recorder loop fences on a failed worker start.
                raise
            self._metrics["identity_prefetch_started"] += 1

    def _run_receive_prefetch(self) -> None:
        try:
            self._prefetch_receive_block()
        except Exception as exc:
            # A failed/uncertain durable reservation must not create a second
            # allocator or turn into successful ACKs. Burn whatever was reserved.
            with self._append_condition:
                self._failed_error = f"{type(exc).__name__}: {exc}"[:300]
                self._metrics["identity_prefetch_errors"] += 1
                self._metrics["recorder_errors"] += 1
                self._reject_pending_locked()
                self._append_condition.notify_all()
            self._wake.set()

    def _prefetch_receive_block(self) -> None:
        """Reserve one disjoint durable range while the writer still has IDs."""
        if (self._identity_coordinator is None or self._stop.is_set()
                or self._identity_block_size != self.RECEIVE_IDENTITY_BLOCK_SIZE
                or self._checkpoint_interval_seconds != self.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS
                or not self._identity_refill.acquire(blocking=False)):
            return
        try:
            with self._lock:
                if (self._identity_standby or not self._identity_end or self._failed_error
                        or self._identity_end - self._identity_next > self._identity_block_size // 4):
                    return
            reserved = self._reserve_block(self._identity_block_size)
            with self._lock:
                self._identity_standby = reserved
        finally:
            self._identity_refill.release()

    def _reserve_block(self, block_size: int) -> tuple[int, ...]:
        coordinator = self._identity_coordinator
        started_ns = monotonic_ns()
        try:
            reserved = coordinator.reserve_range(
                source=self._identity_source,
                timeframe=self._identity_timeframe,
                count=block_size,
            )
        finally:
            duration_ns = max(0, monotonic_ns() - started_ns)
            with self._append_condition:
                self._metrics["identity_reservation_count"] += 1
                self._metrics["identity_reservation_total_ns"] += duration_ns
                self._metrics["identity_reservation_max_ns"] = max(
                    self._metrics["identity_reservation_max_ns"], duration_ns
                )
        if (
            len(reserved) != block_size
            or reserved[0] <= 0
            or reserved[0] < self._identity_end
            or reserved != tuple(range(reserved[0], reserved[0] + block_size))
        ):
            raise SpoolRecorderError("durable receive identity allocator returned an invalid range")
        with self._append_condition:
            self._metrics["identity_reserved_ids"] += block_size
        return reserved

    def _reject_pending_locked(self) -> None:
        """Fail unstarted writes without pretending that any frame was durable."""
        error = SpoolRecorderError(self._failed_error or "durable recorder fenced")
        self._metrics["append_cancelled_before_write_count"] += len(self._append_pending)
        self._settle_append_requests_locked(self._append_pending, error=error)
        self._append_pending.clear()

    def _observe_append_pressure_locked(self, elapsed_ns: int) -> None:
        """Adapt only the default embedded collector after a completed write."""
        if self._append_batch_wait_seconds != self.DEFAULT_APPEND_BATCH_WAIT_SECONDS:
            return
        if elapsed_ns >= self.APPEND_PRESSURE_ENTER_NS:
            self._append_pressure_active = True
            self._append_pressure_fast_groups = 0
        elif self._append_pressure_active:
            if elapsed_ns <= self.APPEND_PRESSURE_EXIT_NS:
                self._append_pressure_fast_groups += 1
                if self._append_pressure_fast_groups >= self.APPEND_PRESSURE_EXIT_GROUPS:
                    self._append_pressure_active = False
                    self._append_pressure_fast_groups = 0
            else:
                self._append_pressure_fast_groups = 0

    def _embedded_collection_pressured_locked(self) -> bool:
        # A handful of fast append fsyncs cannot establish healthy storage
        # while FULL-sync SQLite/checkpoint I/O is still stalling on the same
        # device. Reuse the existing bounded recent-pressure horizon.
        return (self._append_batch_wait_seconds == self.DEFAULT_APPEND_BATCH_WAIT_SECONDS
                and (self._append_pressure_active or self._storage_pressure_recent_locked()))

    def _effective_append_target_locked(self, pressured: bool) -> int:
        if pressured:
            return min(self.PRESSURED_APPEND_READY_GROUP_SIZE, self._append_queue_capacity)
        return self._append_ready_target

    def _effective_append_wait_locked(self) -> float:
        if self._embedded_collection_pressured_locked():
            return self.PRESSURED_APPEND_BATCH_WAIT_SECONDS
        return self._append_batch_wait_seconds

    def _flush_append_groups(self) -> None:
        while True:
            with self._append_condition:
                if self._failed_error is not None:
                    self._reject_pending_locked()
                if not self._append_pending:
                    self._append_flushing = False
                    self._append_condition.notify_all()
                    return
                # A request already queued while the prior fsync was running
                # must not pay a fresh collection window. Coalesce up to the
                # ready target or the oldest request's existing time budget.
                oldest = self._append_pending[0]
                effective_wait = self._effective_append_wait_locked()
                pressured_collection = self._embedded_collection_pressured_locked()
                target = self._effective_append_target_locked(pressured_collection)
                collection_deadline_ns = min(
                    oldest["enqueued_at_monotonic_ns"] + int(effective_wait * 1e9),
                    oldest["deadline_ns"],
                )
                while (
                    len(self._append_pending) < target
                    and not (self._append_batch_wait_seconds == self.DEFAULT_APPEND_BATCH_WAIT_SECONDS
                             and _embedded_append_ready(self._append_pending, target,
                                                        pressured=pressured_collection))
                    and self._failed_error is None
                    and not self._closing
                    and self._append_batch_wait_seconds > 0
                ):
                    # A synchronous worker holds one of sixteen option slots
                    # through fsync. Once options queue, do not spend the
                    # extended pressure window waiting for more workers.
                    if pressured_collection and any(item.get("delayed_option") for item in self._append_pending):
                        collection_deadline_ns = min(collection_deadline_ns,
                            oldest["enqueued_at_monotonic_ns"] + int(self.DEFAULT_APPEND_BATCH_WAIT_SECONDS * 1e9))
                    remaining = (collection_deadline_ns - monotonic_ns()) / 1e9
                    if remaining <= 0:
                        break
                    self._append_condition.wait(remaining)
                check_ns = monotonic_ns()
                if self._append_pending and any(
                    item["deadline_ns"] <= check_ns for item in self._append_pending[:64]
                ):
                    self._fence_append_deadline_locked()
                if self._failed_error is not None:
                    self._reject_pending_locked()
                if not self._append_pending:
                    self._append_flushing = False
                    self._append_condition.notify_all()
                    return
                end = min(64, len(self._append_pending))
                # Do not cut through an asynchronous receipt's group.
                if end < len(self._append_pending):
                    boundary = self._append_pending[end]["group"]
                    if boundary is not None:
                        while end and self._append_pending[end - 1]["group"] is boundary:
                            end -= 1
                batch = self._append_pending[:end]
                del self._append_pending[:end]
                if pressured_collection:
                    self._metrics["append_pressure_collection_batches"] += 1
                    self._metrics["append_pressure_collection_records"] += len(batch)
                self._append_in_flight += len(batch)
                self._append_active_requests = batch
                append_started_ns = monotonic_ns()
                queue_waits = [
                    max(0, append_started_ns - int(item["enqueued_at_monotonic_ns"]))
                    for item in batch
                ]
            # Reserve durable IDs after releasing the callback-facing append
            # condition. The broker callback can continue enqueueing while the
            # append worker performs its small SQLite range reservation.
            receive_identities = self._reserve_receive_identities(len(batch))
            payloads = []
            for item, receive_identity_ns in zip(batch, receive_identities):
                payloads.append({
                    "record": item["record_payload"],
                    "received_at_ns": time_ns(),
                    "receive_identity_ns": receive_identity_ns,
                })

            # Identity reservation can wait on SQLite or be descheduled.
            # Recheck the fence immediately before starting physical writes;
            # no new fsync should begin for already-cancelled ownership.
            with self._append_condition:
                before_write_ns = monotonic_ns()
                if self._failed_error is None and any(
                    item["deadline_ns"] <= before_write_ns for item in batch
                ):
                    self._fence_append_deadline_locked()
                if self._failed_error is not None:
                    error = SpoolRecorderError(self._failed_error)
                    self._settle_append_requests_locked(batch, error=error)
                    self._metrics["append_cancelled_before_write_count"] += len(batch)
                    self._append_in_flight -= len(batch)
                    self._append_active_requests = []
                    self._append_flushing = False
                    self._reject_pending_locked()
                    self._append_condition.notify_all()
                    return

            # Time only the durable spool append/fsync call. Identity
            # reservation and payload construction are reported separately.
            append_started_ns = monotonic_ns()
            try:
                offsets = self.spool.append_many(payloads)
                if len(offsets) != len(batch):
                    raise RuntimeError("durable spool returned incomplete append offsets")
            except Exception as exc:
                append_duration_ns = max(0, monotonic_ns() - append_started_ns)
                capacity_rejection = isinstance(exc, SpoolFullError)
                error_cls = SpoolBackpressureError if capacity_rejection else SpoolRecorderError
                error = error_cls(
                    f"spool append group failed: {type(exc).__name__}: {exc}"
                )
                with self._append_condition:
                    failed = batch + self._append_pending
                    self._append_pending.clear()
                    self._append_in_flight = 0
                    self._append_active_requests = []
                    self._metrics["append_queue_wait_total_ns"] += sum(queue_waits)
                    self._metrics["append_queue_wait_max_ns"] = max(
                        self._metrics["append_queue_wait_max_ns"], max(queue_waits, default=0)
                    )
                    self._metrics["append_fsync_count"] += 1
                    self._metrics["append_fsync_total_ns"] += append_duration_ns
                    self._metrics["append_fsync_max_ns"] = max(
                        self._metrics["append_fsync_max_ns"], append_duration_ns
                    )
                    if capacity_rejection:
                        # Capacity exhaustion rejects this unacknowledged group,
                        # but does not imply spool corruption or a failed writer.
                        # The SQLite recorder can continue draining committed frames.
                        self._metrics["spool_capacity_rejections"] += len(failed)
                    else:
                        self._failed_error = str(error)[:300]
                        self._metrics["recorder_errors"] += 1
                    self._append_flushing = False
                    self._settle_append_requests_locked(failed, error=error)
                    self._append_condition.notify_all()
                    if not capacity_rejection:
                        self._wake.set()
                return

            append_duration_ns = max(0, monotonic_ns() - append_started_ns)
            with self._append_condition:
                completion_ns = monotonic_ns()
                if self._failed_error is None and any(item["deadline_ns"] <= completion_ns for item in batch):
                    self._fence_append_deadline_locked()
                if self._failed_error is not None:
                    # SQLite/checkpoint failure can fence the recorder during
                    # fsync. Bytes remain replayable, never acknowledge as live.
                    error = SpoolRecorderError(self._failed_error)
                    for item in batch:
                        if item["error"] is None:
                            item["error"] = error
                    self._reject_pending_locked()
                self._metrics["append_queue_wait_total_ns"] += sum(queue_waits)
                self._metrics["append_queue_wait_max_ns"] = max(
                    self._metrics["append_queue_wait_max_ns"], max(queue_waits, default=0)
                )
                self._metrics["append_fsync_count"] += 1
                self._metrics["append_fsync_total_ns"] += append_duration_ns
                self._metrics["append_fsync_max_ns"] = max(
                    self._metrics["append_fsync_max_ns"], append_duration_ns
                )
                self._append_fsync_samples_ns.append(append_duration_ns)
                self._observe_append_pressure_locked(append_duration_ns)
                self._observe_storage_pressure_locked(append_duration_ns, phase="append")
                self._last_durable_append_at = monotonic()
                self._append_in_flight -= len(batch)
                self._append_active_requests = []
                self._metrics["spool_appended"] += len(batch)
                self._metrics["spool_append_batches"] += 1
                self._metrics["max_spool_append_batch_size"] = max(
                    self._metrics["max_spool_append_batch_size"], len(batch)
                )
                for item, offset in zip(batch, offsets):
                    if item["error"] is not None:
                        # Timeout fenced the live admission while the OS write
                        # was in flight; preserve the frame for journal replay.
                        self._metrics["append_late_durable_count"] += 1
                    else:
                        item["offset"] = offset
                self._settle_append_requests_locked(batch)
                self._append_condition.notify_all()
                self._wake.set()

    def start(self) -> None:
        with self._lock:
            if self._closed or self._closing:
                raise RuntimeError("spool recorder is closing or closed")
            if self._failed_error is not None:
                raise SpoolRecorderError(self._failed_error)
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = Thread(
                target=self._run,
                name="shared-index-spool-recorder",
                daemon=True,
            )
            try:
                self._thread.start()
            except Exception:
                self._thread = None
                raise
        self._wake.set()

    def retry_after_failure(self) -> bool:
        """Restart a failed recorder from its durable checkpoint.

        Replaying from the last checkpoint is safe: SQLite admission identities
        make a commit-before-checkpoint retry idempotent. The spool is never
        truncated as part of recovery.
        """
        with self._lock:
            if self._closed or self._closing:
                raise RuntimeError("spool recorder is closing or closed")
            thread = self._thread
            if thread is not None and thread.is_alive():
                return False
            if self._failed_error is None:
                return False
            # A timed-out append can still be inside fsync. Never manufacture a
            # second owner or clear the fence before its outcome is known.
            if (self._append_in_flight or self._append_flushing
                    or (self._checkpoint_thread is not None and self._checkpoint_thread.is_alive())
                    or (self._identity_prefetch_thread is not None
                        and self._identity_prefetch_thread.is_alive())):
                return False
            spool_state = self.spool.try_snapshot()
            if spool_state is None:
                return False
            if spool_state.get("failed"):
                # A recorder worker can be restarted after a transient SQLite
                # failure, but not after the underlying append-only spool has
                # fenced itself (for example, uncertain directory durability
                # after compaction). Clearing only the recorder error would
                # otherwise report a healthy worker over a permanently fenced
                # admission device.
                raise SpoolRecorderError(
                    "cannot restart recorder while durable spool is fenced: "
                    f"{spool_state.get('error') or 'unknown spool failure'}"
                )
            # If a checkpoint failed after SQLite commit, replay from our
            # last confirmed physical cursor. The spool was not reclaimed.
            # Even if replace succeeded before a failed directory fsync,
            # a redundant replay is safe by the durable receive identity.
            self._cursor = self._checkpoint_cursor
            self._checkpoint_dirty_frames = 0
            self._checkpoint_dirty_since = None
            self._checkpoint_claimed_frames = 0
            self._checkpoint_following_since = None
            self._checkpoint_worker_error = None
            self._checkpoint_thread = None
            self._failed_error = None
            self._stop.clear()
            worker = Thread(
                target=self._run,
                name="shared-index-spool-recorder",
                daemon=True,
            )
            self._thread = worker
            try:
                worker.start()
            except Exception as exc:
                self._failed_error = f"{type(exc).__name__}: {exc}"[:300]
                self._metrics["recorder_errors"] += 1
                raise SpoolRecorderError("failed to restart durable spool recorder") from exc
        self._wake.set()
        return True

    def _read_batch(
        self, *, after_offset: int | None = None, limit: int | None = None
    ) -> list[tuple[int, int, dict[str, Any]]]:
        if after_offset is None:
            with self._lock:
                after_offset = self._cursor
        read_started_ns, cpu_started = monotonic_ns(), thread_time_ns()
        iterator = self.spool.replay_with_offsets(after_offset=after_offset)
        try:
            frames = list(islice(iterator, self._batch_size if limit is None else limit))
        finally:
            iterator.close()
        elapsed = max(0, monotonic_ns() - read_started_ns)
        cpu_elapsed = max(0, thread_time_ns() - cpu_started)
        with self._lock:
            self._metrics["replay_read_cpu_total_ns"] += cpu_elapsed
            self._metrics["replay_read_cpu_max_ns"] = max(
                self._metrics["replay_read_cpu_max_ns"], cpu_elapsed)
            self._metrics["replay_pages_read"] += 1
            self._metrics["replay_frames_read"] += len(frames)
            self._metrics["replay_read_total_ns"] += elapsed
            self._metrics["replay_read_max_ns"] = max(
                self._metrics["replay_read_max_ns"], elapsed
            )
        return frames

    def _idle_checkpoint_timeout(self) -> float | None:
        """Only a dirty durable checkpoint requires a timed idle wakeup.

        The recorder alone owns the read cursor and dirty watermark. Append,
        writer failure, startup and shutdown publish explicit wakeups.
        """
        with self._lock:
            deadline = self._checkpoint_due_at_locked()
            wal_deadline = self._wal_checkpoint_due_at_locked()
            deadlines = [value for value in (deadline, wal_deadline) if value is not None]
            return max(0., min(deadlines) - monotonic()) if deadlines else None

    def _legacy_compaction_due(self, committed_offset: int) -> bool:
        """Keep optional copy/rename I/O out of busy append periods when safe.

        This is only a scheduling hint. The existing compaction path still
        verifies the actual extent, persists checkpoint zero and fsyncs the
        replacement. Hard spool capacity and all admission fences remain.
        """
        if committed_offset < self.COMPACTION_THRESHOLD_BYTES:
            return False
        extent = self.spool.published_durable_bytes()
        if committed_offset * 2 < extent:
            return False
        pressure_limit = min(self.COMPACTION_PRESSURE_BYTES, max(1, self.spool.max_bytes // 2))
        if extent >= pressure_limit or self._stop.is_set():
            return True
        # The exclusive IPC child's local queue is empty between commands.
        # That is not evidence of idle ingress: the parent's pending groups
        # are invisible here, and compaction can race their next fsync.
        # Keep the legacy file intact below the existing pressure watermark
        # in this mode; the usual durable checkpoint remains authoritative.
        # Capacity-pressure and shutdown paths above still run the original
        # crash-safe compaction protocol. No change to the on-disk format.
        with self._lock:
            # Do not compact an idle-looking spool while a durable suffix
            # is still awaiting historical materialization. Hard capacity
            # and shutdown checks above retain priority.
            if self._independent_checkpoint and self._durable_backlog_locked():
                self._metrics["spool_compaction_pressure_deferrals"] += 1
                return False
            # A short gap between ACK and the next enqueue is still live
            # ingress. Avoid racing the next fsync with a copy and rename.
            # The hard capacity and shutdown checks above always win.
            if (self._exclusive_append or self._append_pending
                    or self._append_in_flight or self._append_flushing
                    or (self._independent_checkpoint and self._append_recently_active_locked())):
                self._metrics["spool_compaction_pressure_deferrals"] += 1
                return False
        return True

    def _wait_for_durable_collection(self, frames, wait: float, target: int, appended: int,
                                     *, late_recovery: bool = False) -> None:
        """End optional coalescing when the durable target is ready or headroom shrinks.

        Only the materializer consumes its wake event. The producer count is
        a monotonic hint, not a delivery receipt: the actual suffix is always
        reread from the verified spool. Capturing the count after the first
        read is conservative if an append raced that read. No additional
        timed wait is started when the target is reached, pressure changes,
        or shutdown is requested. Older/custom policies retain their window.
        """
        deadline = monotonic() + wait
        while not self._stop.is_set():
            self._wake.clear()
            with self._lock:
                if (self._durable_backlog_locked() >= target
                        or self._metrics["spool_appended"] - appended >= target - len(frames)):
                    self._metrics["commit_collection_target_ready_count"] += 1
                    return
                if self._failed_error is not None:
                    return
                remaining = max(0., deadline - monotonic())
                if not remaining:
                    return
                # A newly completed slow storage operation can invalidate
                # the headroom estimate made before collection. Preserve the
                # original late-recovery cap and original ingress clocks.
                allowed = (self._late_ingress_recovery_wait(frames, remaining)
                           if late_recovery else self._limit_collection_by_ingress_age(frames, remaining))
                if allowed <= 0:
                    self._metrics["commit_collection_new_pressure_exit_count"] += 1
                    return
                deadline = min(deadline, monotonic() + allowed)
            self._wake.wait(max(0., deadline - monotonic()))

    def _run(self) -> None:
        while True:
            try:
                # Clear before inspecting either the failure latch or spool.
                # No concurrent append, failure or shutdown wakeup can be lost
                # between the predicate read and the following idle wait.
                self._wake.clear()
                self._schedule_receive_prefetch()
                with self._lock:
                    if self._failed_error is not None and not self._stop.is_set():
                        return
                    batch_limit = self._effective_commit_limit_locked()
                    overlapping_checkpoint = bool(self._checkpoint_claimed_frames)
                    if overlapping_checkpoint:
                        # Keep the existing worst-case recovery debt bound:
                        # 511 prior dirty + 512 newly committed observations.
                        # If the cursor writer is still slow at this bound,
                        # backpressure only the materializer, not live ACKs.
                        # Retain the PR's checkpoint-aware batch calculation.
                        # It enforces the recovery-debt bound while allowing
                        # pressure-aware draining of durable observations.
                        batch_limit = self._commit_limit_while_checkpoint_locked()
                        if not batch_limit:
                            self._metrics["checkpoint_independent_bound_waits"] += 1
                    expansion = batch_limit > self._batch_size and not self._previous_commit_full
                    pressure_expansion = expansion and self._storage_pressure_recent_locked()
                    ready_expansion = expansion and not pressure_expansion
                if not batch_limit:
                    self._join_independent_checkpoint()
                    continue
                frames = (self._read_batch() if batch_limit == self._batch_size
                          else self._read_batch(limit=batch_limit))
                if not frames:
                    with self._lock:
                        self._previous_commit_full = False
                    self._flush_checkpoint_if_due(force=self._stop.is_set())
                    if self._segmented_spool:
                        self._retire_committed_segments()
                    self._maybe_wal_checkpoint()
                    if self._stop.is_set():
                        return  # append worker has already retired
                    # No speculative spool scans or segment-maintenance lock
                    # acquisitions while caught up. A dirty recovery cursor
                    # still flushes at its original deadline without new ticks.
                    self._wake.wait(self._idle_checkpoint_timeout())
                    continue
                with self._lock:
                    collection_wait = self._effective_commit_wait_locked()
                # The historical worker may coalesce only while the oldest
                # durable observation has headroom. Never extend the live
                # receipt or wait for a larger prefix when storage is behind.
                age_limited_wait = self._limit_collection_by_ingress_age(frames, collection_wait)
                if age_limited_wait < collection_wait:
                    with self._lock:
                        self._metrics["commit_ingress_age_collection_shortened"] += 1
                # A stale core callback may have spent more than the whole
                # history budget in the *transport*, before append fsync. If
                # every such callback forces a tiny SQLite FULL-sync commit,
                # it takes disk bandwidth from incoming healthy callbacks
                # and prevents recovery. Only under observed pressure and
                # the production policy, give newly durable, already-late
                # frames a bounded recovery collection opportunity. The
                # original ingress timestamp and gate accounting never change.
                recovery_wait = 0.
                with self._lock:
                    # Checkpoint overlap must not introduce a larger
                    # collection target or extra recovery wait.
                    collection_limit = (
                        min(self._batch_size, batch_limit)
                        if overlapping_checkpoint
                        else self._collection_target_locked(batch_limit)
                    )
                    collection_appended = self._metrics["spool_appended"]
                    if (not overlapping_checkpoint
                            and age_limited_wait == 0.
                            and len(frames) < collection_limit
                            and self._independent_checkpoint
                            and self._storage_pressure_recent_locked()):
                        recovery_wait = self._late_ingress_recovery_wait(
                            frames, collection_wait
                        )
                collection_wait = max(age_limited_wait, recovery_wait)
                if (len(frames) < collection_limit and collection_wait > 0
                        and not self._stop.is_set()):
                    # Production collection has a fixed absolute deadline,
                    # but ready durable work or newly measured pressure may
                    # end it early. No callback waits on this materializer.
                    if self._independent_checkpoint:
                        self._wait_for_durable_collection(
                            frames, collection_wait, collection_limit, collection_appended,
                            late_recovery=bool(recovery_wait))
                    else:
                        self._stop.wait(collection_wait)
                    # Read just the new suffix; never decode existing frames twice.
                    # We waited only because the original target was short.
                    # If pressure already selected a larger bounded target,
                    # drain the entire ready durable prefix in this same pass
                    # rather than forcing another FULL-sync SQLite transaction.
                    end = frames[-1][1]
                    # The frame boundary has already been verified by replay.
                    # If the published durable extent is unchanged, avoid
                    # another descriptor pin / boundary read / empty iterator.
                    # A later append is drained on the next recorder pass;
                    # its wakeup is not cleared by this shortcut.
                    skip = self.spool.at_verified_durable_end(end)
                    tail = [] if skip else self._read_batch(
                        after_offset=end,
                        limit=batch_limit - len(frames),
                    )
                    frames.extend(tail)
                    with self._lock:
                        self._metrics["commit_active_collection_batches"] += int(
                            collection_wait > self._batch_wait_seconds)
                        self._metrics["commit_coalesced_batches"] += 1
                        self._metrics["commit_coalesced_frames"] += len(tail)
                        if recovery_wait:
                            self._metrics["commit_late_ingress_recovery_batches"] += 1
                            self._metrics["commit_late_ingress_recovery_frames"] += len(tail)
                        if (self._batch_wait_seconds == self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS
                                and collection_wait > self.ACTIVE_COMMIT_BATCH_WAIT_SECONDS):
                            self._metrics["commit_pressure_collection_batches"] += 1
                            self._metrics["commit_pressure_collection_frames"] += len(tail)
                        self._metrics["commit_empty_tail_read_skips"] += int(skip)
                elif (len(frames) < batch_limit and not self._stop.is_set()
                      and not self.spool.at_verified_durable_end(frames[-1][1])):
                    tail = self._read_batch(
                        after_offset=frames[-1][1],
                        limit=batch_limit - len(frames),
                    )
                    if tail:
                        frames.extend(tail)
                        with self._lock:
                            self._metrics["commit_coalesced_batches"] += 1
                            self._metrics["commit_coalesced_frames"] += len(tail)
                requests = []
                for _start, _end, payload in frames:
                    if self._hydrate_record:
                        record = self._record(payload)
                    else:
                        record = payload.get("record")
                        if not isinstance(record, dict):
                            raise ValueError("spool frame record must be a mapping")
                    received_at_ns = payload.get("received_at_ns")
                    receive_identity_ns = payload.get(
                        "receive_identity_ns", received_at_ns
                    )
                    if (
                        isinstance(received_at_ns, bool)
                        or not isinstance(received_at_ns, int)
                        or received_at_ns <= 0
                    ):
                        raise ValueError("spool frame has invalid receive timestamp")
                    if (
                        isinstance(receive_identity_ns, bool)
                        or not isinstance(receive_identity_ns, int)
                        or receive_identity_ns <= 0
                    ):
                        raise ValueError("spool frame has invalid stable receive identity")
                    requests.append({
                        "record": record,
                        "received_at_ns": received_at_ns,
                        "receive_identity_ns": receive_identity_ns,
                        "enqueued_at_monotonic_ns": monotonic_ns(),
                    })
                commit_started, commit_cpu_started = monotonic_ns(), thread_time_ns()
                results = self._commit_batch(requests)
                commit_elapsed = max(0, monotonic_ns() - commit_started)
                commit_cpu_elapsed = max(0, thread_time_ns() - commit_cpu_started)
                if len(results) != len(frames):
                    raise RuntimeError("SQLite recorder returned incomplete batch acknowledgements")
                # Measure each frame once at confirmed SQLite commit, before
                # checkpoint/retirement I/O. Persisted wall timestamps survive
                # process restart; clock regressions are invalid evidence.
                commit_wall_ns = time_ns()
                ages = []
                ingress_timestamp_count = 0
                for _start, _end, payload in frames:
                    ingress_wall_ns = payload["record"].get("received_at_wall_ns")
                    if type(ingress_wall_ns) is int and ingress_wall_ns > 0:
                        ingress_timestamp_count += 1
                    else:
                        # Old spool formats may lack a broker receipt time.
                        # Expose fallback count; qualification requires full
                        # ingress timestamp coverage on its fresh workload.
                        ingress_wall_ns = payload["received_at_ns"]
                    ages.append(commit_wall_ns - ingress_wall_ns)
                valid_ages = [age for age in ages if age >= 0]
                over_budget = sum(age > self.HISTORICAL_MATERIALIZATION_BUDGET_NS for age in valid_ages)
                # The in-memory read cursor advances only after the entire
                # SQLite batch commits. Disk recovery may lag; all those
                # bytes remain durable in the spool and replay is idempotent.
                next_offset = frames[-1][1]
                with self._lock:
                    self._cursor = next_offset
                    self._metrics["historical_materialization_count"] += len(ages)
                    self._metrics["historical_materialization_ingress_timestamp_count"] += ingress_timestamp_count
                    self._metrics["historical_materialization_over_budget_count"] += over_budget
                    self._metrics["historical_materialization_clock_invalid_count"] += len(ages) - len(valid_ages)
                    self._metrics["historical_materialization_max_ns"] = max(
                        self._metrics["historical_materialization_max_ns"], max(valid_ages, default=0))
                    self._observe_storage_pressure_locked(commit_elapsed, phase="commit")
                    self._checkpoint_dirty_frames += len(frames)
                    self._wal_dirty_frames += len(frames)
                    if self._checkpoint_claimed_frames:
                        self._metrics["checkpoint_independent_overlap_frames"] += len(frames)
                        if self._checkpoint_following_since is None:
                            self._checkpoint_following_since = monotonic()
                    if self._checkpoint_dirty_since is None:
                        self._checkpoint_dirty_since = monotonic()
                # Avoid taking the spool fsync lock just to read its size
                # below the compaction threshold.
                reclaimed = 0
                if self._segmented_spool:
                    self._flush_checkpoint_if_due()
                    self._retire_committed_segments()
                elif self._legacy_compaction_due(next_offset):
                    # A physical offset reset cannot overlap a cursor rename.
                    self._join_independent_checkpoint()
                    reclaimed = self._compact_legacy_prefix(next_offset, len(frames))
                else:
                    self._flush_checkpoint_if_due()
                self._maybe_wal_checkpoint()
                with self._lock:
                    self._sqlite_commit_samples_ns.append(commit_elapsed)
                    self._metrics["sqlite_commit_cpu_total_ns"] += commit_cpu_elapsed
                    self._metrics["sqlite_commit_cpu_max_ns"] = max(
                        self._metrics["sqlite_commit_cpu_max_ns"], commit_cpu_elapsed)
                    self._metrics["sqlite_commit_total_ns"] += commit_elapsed
                    self._metrics["sqlite_commit_max_ns"] = max(
                        self._metrics["sqlite_commit_max_ns"], commit_elapsed)
                    if pressure_expansion and len(frames) > self._batch_size:
                        self._metrics["commit_storage_pressure_expanded_batches"] += 1
                        self._metrics["commit_storage_pressure_extra_frames"] += len(frames) - self._batch_size
                    if ready_expansion and len(frames) > self._batch_size:
                        self._metrics["commit_ready_backlog_expanded_batches"] += 1
                        self._metrics["commit_ready_backlog_extra_frames"] += len(frames) - self._batch_size
                    self._previous_commit_full = len(frames) >= self._batch_size
                    self._metrics["commit_backlog_expanded_batches"] += int(len(frames) > self._batch_size)
                    self._metrics["commit_backlog_extra_frames"] += max(0, len(frames) - self._batch_size)
                    self._metrics["batches"] += 1
                    self._metrics["sqlite_committed"] += sum(bool(value) for value in results)
                    self._metrics["sqlite_duplicates"] += sum(not bool(value) for value in results)
                    self._metrics["spool_compactions"] += int(reclaimed > 0)
                    self._metrics["spool_bytes_reclaimed"] += reclaimed
                    self._metrics["max_batch_size"] = max(
                        self._metrics["max_batch_size"], len(frames)
                    )
            except Exception as exc:
                with self._lock:
                    self._failed_error = f"{type(exc).__name__}: {exc}"[:300]
                    self._metrics["recorder_errors"] += 1
                    self._append_condition.notify_all()
                return

    def _compact_legacy_prefix(self, next_offset: int, frame_count: int) -> int:
        """Measure the full checkpoint/compaction protocol, even on failure."""
        started, cpu_started = monotonic_ns(), thread_time_ns()
        reclaimed = 0
        completed = False
        try:
            # Confirm checkpoint zero BEFORE changing the physical file.
            self._persist_checkpoint(0)
            with self._lock:
                self._cursor = 0
            reclaimed = self.spool.compact_prefix(next_offset)
            if not reclaimed:
                # Deferred copy: restore the checkpoint for the original file.
                with self._lock:
                    self._cursor = next_offset
                    self._checkpoint_dirty_frames = frame_count
                    self._checkpoint_dirty_since = monotonic()
                self._flush_checkpoint_if_due(force=True)
            completed = True
            return reclaimed
        finally:
            elapsed = max(0, monotonic_ns() - started)
            cpu_elapsed = max(0, thread_time_ns() - cpu_started)
            with self._lock:
                metrics = self._metrics
                metrics["legacy_compaction_count"] += 1
                metrics["legacy_compaction_deferred_count"] += int(completed and not reclaimed)
                metrics["legacy_compaction_error_count"] += int(not completed)
                metrics["legacy_compaction_total_ns"] += elapsed
                metrics["legacy_compaction_max_ns"] = max(metrics["legacy_compaction_max_ns"], elapsed)
                metrics["legacy_compaction_cpu_total_ns"] += cpu_elapsed
                metrics["legacy_compaction_cpu_max_ns"] = max(metrics["legacy_compaction_cpu_max_ns"], cpu_elapsed)

    def _limit_collection_by_ingress_age(self, frames, wait: float) -> float:
        """Use actual earliest ingress, not the later spool-fsync timestamp.

        Arrival ordering across lanes need not match receive wall-clock order.
        Reserve at least half the unchanged SLO for real SQLite work. If
        a recent completed commit/checkpoint took longer, give it that much
        headroom instead of spending the same fixed budget on collection.
        Missing legacy clocks fall back to the journal receipt; invalid future
        clocks cannot justify any optional collection.
        """
        if wait <= 0 or not frames:
            return wait
        now = time_ns()
        oldest = now
        for _start, _end, payload in frames:
            stamp = payload["record"].get("received_at_wall_ns")
            if type(stamp) is not int or stamp <= 0:
                stamp = payload.get("received_at_ns")
            if type(stamp) is not int or stamp <= 0 or stamp > now:
                return 0.
            oldest = min(oldest, stamp)
        budget = self.HISTORICAL_MATERIALIZATION_BUDGET_NS
        reserve = budget // 2
        recent = getattr(self, "_recent_historical_stall", None)
        if recent is not None and 0 <= monotonic() - recent[0] <= self.COMMIT_PRESSURE_WINDOW_SECONDS:
            reserve = max(reserve, min(budget, recent[1]))
        remaining = budget - reserve - (now - oldest)
        return min(wait, max(0., remaining / 1e9))

    def _late_ingress_recovery_wait(self, frames, wait: float) -> float:
        """Bound late-only recovery collection by actual append receipt age.

        Only already-breached ingress may use its spool receipt for this
        scheduling decision. Never do so for a frame that can still meet the
        unchanged 500ms SLO, and never restart the normal 12ms collection
        window for an old spool backlog. Both clocks must be valid. This
        does not change ingress-to-commit latency measurement.
        """
        if wait <= 0 or not frames:
            return 0.
        now = time_ns()
        budget = self.HISTORICAL_MATERIALIZATION_BUDGET_NS
        cap = int(self.DEFAULT_COMMIT_BATCH_WAIT_SECONDS * 1e9)
        remaining = min(cap, int(wait * 1e9))
        late = False
        reserve = budget // 2
        recent = self._recent_historical_stall
        if recent is not None and 0 <= monotonic() - recent[0] <= self.COMMIT_PRESSURE_WINDOW_SECONDS:
            reserve = max(reserve, min(budget, recent[1]))
        for _start, _end, payload in frames:
            ingress = payload["record"].get("received_at_wall_ns")
            receipt = payload.get("received_at_ns")
            if (type(ingress) is not int or type(receipt) is not int
                    or not 0 < ingress <= receipt <= now):
                return 0.
            if now - ingress > budget:
                late = True
                remaining = min(remaining, cap - (now - receipt))
            else:
                remaining = min(remaining, budget - reserve - (now - ingress))
        return max(0., remaining / 1e9) if late else 0.

    def _wal_checkpoint_due_at_locked(self) -> float | None:
        if (getattr(self, "_wal_checkpoint", None) is None or self._wal_checkpoint_inflight
                or self._stop.is_set()
                or self._wal_dirty_frames < self.WAL_CHECKPOINT_THRESHOLD_FRAMES):
            return None
        due = self._wal_checkpoint_retry_at
        if self._wal_dirty_frames < self.WAL_CHECKPOINT_MAX_DEFER_FRAMES:
            # Avoid overlapping optional maintenance syncs on the same
            # storage. Cursor completion wakes the materializer; the hard
            # WAL debt bound still takes precedence.
            if getattr(self, "_checkpoint_claimed_frames", 0):
                return None
            if (self._append_pending or self._append_in_flight or self._append_flushing
                    or (self._independent_checkpoint
                        and self._durable_backlog_locked() >= self._batch_size)):
                # Append and materialization completion re-evaluate this.
                return None
            if self._last_durable_append_at is not None:
                due = max(due, self._last_durable_append_at + self.CHECKPOINT_APPEND_YIELD_SECONDS)
        return due

    def _maybe_wal_checkpoint(self, *, force: bool = False) -> None:
        """Schedule a single-flight WAL maintenance job; never wait on I/O."""
        with self._lock:
            due = self._wal_checkpoint_due_at_locked()
            if (force and self._wal_checkpoint is not None
                    and not self._wal_checkpoint_inflight and not self._stop.is_set()
                    and not self._closing):
                due = monotonic()
            if due is None or monotonic() < due:
                if (self._wal_checkpoint is not None
                        and self._wal_dirty_frames >= self.WAL_CHECKPOINT_THRESHOLD_FRAMES
                        and not self._stop.is_set()):
                    self._metrics["wal_checkpoint_deferred_count"] += 1
                    if (getattr(self, "_checkpoint_claimed_frames", 0)
                            and self._wal_dirty_frames < self.WAL_CHECKPOINT_MAX_DEFER_FRAMES):
                        self._metrics["wal_checkpoint_cursor_overlap_deferrals"] += 1
                return
            claimed = self._wal_dirty_frames
            self._wal_checkpoint_inflight = True
            worker = Thread(target=self._run_wal_checkpoint, args=(claimed,),
                            name="shared-index-wal-checkpoint", daemon=True)
            self._wal_checkpoint_thread = worker
            try:
                worker.start()
            except Exception as exc:
                self._wal_checkpoint_thread = None
                self._wal_checkpoint_inflight = False
                self._wal_checkpoint_error = type(exc).__name__
                self._metrics["wal_checkpoint_error_count"] += 1
                self._wal_checkpoint_retry_at = monotonic() + self.WAL_CHECKPOINT_ERROR_RETRY_SECONDS

    def _run_wal_checkpoint(self, claimed: int) -> None:
        started = monotonic_ns()
        complete = False
        error = None
        log_frames = completed_frames = 0
        try:
            busy, log_frames, completed_frames = self._wal_checkpoint()
            if (min(busy, log_frames, completed_frames) < 0
                    or completed_frames > log_frames):
                raise RuntimeError("invalid WAL checkpoint result")
            complete = not busy and completed_frames == log_frames
        except Exception as exc:
            # FULL-sync event transactions remain durable in their WAL. Keep
            # the outstanding maintenance debt and expose actual failure;
            # never fence already durable live data merely for a busy reader.
            error = type(exc).__name__
        finally:
            elapsed = max(0, monotonic_ns() - started)
            with self._lock:
                self._metrics["wal_checkpoint_count"] += 1
                # A completed PASSIVE checkpoint is real device pressure.
                # The next collection decision must reserve its observed
                # latency headroom just like cursor/SQLite commit I/O.
                self._observe_storage_pressure_locked(elapsed, phase="wal_checkpoint")
                self._metrics["wal_checkpoint_total_ns"] += elapsed
                self._metrics["wal_checkpoint_max_ns"] = max(
                    self._metrics["wal_checkpoint_max_ns"], elapsed)
                self._metrics["wal_checkpoint_last_ns"] = elapsed
                self._metrics["wal_checkpoint_last_log_frames"] = log_frames
                self._metrics["wal_checkpoint_last_completed_frames"] = completed_frames
                self._wal_checkpoint_samples_ns.append(elapsed)
                self._wal_checkpoint_error = error
                if error is not None:
                    self._metrics["wal_checkpoint_error_count"] += 1
                elif not complete:
                    self._metrics["wal_checkpoint_partial_count"] += 1
                if complete:
                    # Commits made during checkpoint are conservatively
                    # retained as debt for the next maintenance pass.
                    self._wal_dirty_frames = max(0, self._wal_dirty_frames - claimed)
                retry = (self.WAL_CHECKPOINT_ERROR_RETRY_SECONDS if error
                         else self.WAL_CHECKPOINT_RETRY_SECONDS)
                self._wal_checkpoint_retry_at = monotonic() + retry
                self._wal_checkpoint_inflight = False
            self._wake.set()

    def _retire_committed_segments(self) -> None:
        # Never retire a segment based only on the in-memory SQLite cursor.
        # The durable checkpoint must cover it, and offsets are never rebased.
        with self._lock:
            checkpoint = self._checkpoint_cursor
        started = monotonic_ns()
        reclaimed = self.spool.reclaim_committed_prefix(checkpoint)
        if reclaimed:
            elapsed = monotonic_ns() - started
            with self._lock:
                self._metrics["spool_segment_reclaims"] += 1
                self._metrics["spool_bytes_reclaimed"] += reclaimed
                self._metrics["spool_maintenance_total_ns"] += elapsed
                self._metrics["spool_maintenance_max_ns"] = max(self._metrics["spool_maintenance_max_ns"], elapsed)

    def snapshot(self) -> dict[str, Any]:
        append_ack_samples = getattr(self, "_append_ack_samples_ns", ())
        append_fsync_samples = getattr(self, "_append_fsync_samples_ns", ())
        sqlite_commit_samples = getattr(self, "_sqlite_commit_samples_ns", ())
        wal_checkpoint_samples = getattr(self, "_wal_checkpoint_samples_ns", ())
        with self._lock:
            result = dict(self._metrics)
            oldest_pending_ns = (
                max(0, monotonic_ns() - self._append_pending[0]["enqueued_at_monotonic_ns"])
                if self._append_pending else 0
            )
            oldest_in_flight_ns = (
                max(0, monotonic_ns() - self._append_active_requests[0]["enqueued_at_monotonic_ns"])
                if self._append_active_requests else (
                    max(0, monotonic_ns() - self._direct_started_ns) if self._direct_started_ns else 0)
            )
            wal_degraded = (self._wal_checkpoint is not None and (
                self._wal_checkpoint_error is not None
                or self._wal_dirty_frames >= self.WAL_CHECKPOINT_MAX_DEFER_FRAMES))
            storage_degraded = bool(
                wal_degraded or self._failed_error is not None
                or self._append_pressure_active
                or self._storage_pressure_recent_locked()
            )
            if self._failed_error is not None:
                degradation_status = "FENCED"
            elif wal_degraded:
                degradation_status = "DEGRADED_WAL_CHECKPOINT"
            elif self._append_pressure_active or self._storage_pressure_recent_locked():
                degradation_status = "DEGRADED_STORAGE_PRESSURE"
            else:
                degradation_status = "HEALTHY"
            result.update({
                "running": bool(self._thread and self._thread.is_alive()),
                "failed": self._failed_error is not None,
                "error": self._failed_error,
                "batch_size": self._batch_size,
                "commit_storage_pressure_recent": self._storage_pressure_recent_locked(),
                "storage_degraded": storage_degraded,
                "storage_degradation_status": degradation_status,
                "append_ack_p50_ms": _percentile_ms(append_ack_samples, 50.0),
                "append_ack_p95_ms": _percentile_ms(append_ack_samples, 95.0),
                "append_ack_p99_ms": _percentile_ms(append_ack_samples, 99.0),
                "append_ack_max_ms": round(result.get("append_ack_max_ns", 0) / 1_000_000.0, 3),
                "append_fsync_p50_ms": _percentile_ms(append_fsync_samples, 50.0),
                "append_fsync_p95_ms": _percentile_ms(append_fsync_samples, 95.0),
                "append_fsync_p99_ms": _percentile_ms(append_fsync_samples, 99.0),
                "append_fsync_max_ms": round(result.get("append_fsync_max_ns", 0) / 1_000_000.0, 3),
                "sqlite_commit_p50_ms": _percentile_ms(sqlite_commit_samples, 50.0),
                "sqlite_commit_p95_ms": _percentile_ms(sqlite_commit_samples, 95.0),
                "sqlite_commit_p99_ms": _percentile_ms(sqlite_commit_samples, 99.0),
                "sqlite_commit_max_ms": round(result.get("sqlite_commit_max_ns", 0) / 1_000_000.0, 3),
                "wal_checkpoint_p99_ms": _percentile_ms(wal_checkpoint_samples, 99.0),
                "wal_checkpoint_max_ms": round(result.get("wal_checkpoint_max_ns", 0) / 1_000_000.0, 3),
                "wal_checkpoint_last_ms": round(result.get("wal_checkpoint_last_ns", 0) / 1_000_000.0, 3),
                "wal_checkpoint_inflight": self._wal_checkpoint_inflight,
                "wal_checkpoint_observation_debt": self._wal_dirty_frames,
                "wal_checkpoint_error": self._wal_checkpoint_error,
                "wal_checkpoint_execution": "INDEPENDENT_PASSIVE_CONNECTION" if self._wal_checkpoint else "DISABLED",
                "oldest_pending_age_ms": round(max(oldest_pending_ns, oldest_in_flight_ns) / 1_000_000.0, 3),
                "batch_wait_seconds": self._batch_wait_seconds,
                "append_batch_wait_seconds": self._append_batch_wait_seconds,
                "append_effective_batch_wait_seconds": self._effective_append_wait_locked(),
                "append_pressure_active": self._append_pressure_active,
                "append_collection_storage_pressure": self._embedded_collection_pressured_locked(),
                "append_effective_ready_group_size": self._effective_append_target_locked(
                    self._embedded_collection_pressured_locked()),
                "append_ready_group_size": self.APPEND_READY_GROUP_SIZE,
                "append_ack_timeout_seconds": self._append_ack_timeout_seconds,
                "append_worker_alive": bool(self._append_thread and self._append_thread.is_alive()),
                "append_receipt_watchdog_alive": bool(self._append_watchdog_thread and self._append_watchdog_thread.is_alive()),
                "append_execution": "EXCLUSIVE_IPC_OWNER" if self._exclusive_append else "BACKGROUND_APPEND_WORKER",
                "append_queue_depth": len(self._append_pending),
                "append_in_flight": self._append_in_flight,
                "append_queue_capacity": self._append_queue_capacity,
                "append_queue_high_watermark": self._append_queue_high_watermark,
                "append_queue_overflows": self._append_queue_overflows,
                "receive_identity_prefetch_inflight": bool(
                    self._identity_prefetch_thread and self._identity_prefetch_thread.is_alive()),
                "receive_identity_standby_ids": len(self._identity_standby),
                "receive_identity_block_size": self._identity_block_size,
                "receive_identity_cache_remaining": self._identity_end - self._identity_next,
                "append_oldest_pending_age_ns": oldest_pending_ns,
                "append_oldest_in_flight_age_ns": oldest_in_flight_ns,
                "checkpoint_path": str(self.checkpoint_path),
                "committed_offset": self._cursor,
                "checkpoint_interval_seconds": self._checkpoint_interval_seconds,
                "recorder_idle_wait_policy": "APPEND_EVENT_OR_CHECKPOINT_DEADLINE",
                "checkpoint_max_frames": self._checkpoint_max_frames,
                "checkpoint_execution": ("INDEPENDENT_BOUNDED_WRITER"
                                         if self._independent_checkpoint else "MATERIALIZER_THREAD"),
                "checkpoint_inflight_frames": self._checkpoint_claimed_frames,
                "checkpoint_worker_error": self._checkpoint_worker_error,
                "checkpoint_dirty_frames": self._checkpoint_dirty_frames,
                "checkpoint_lag_bytes": max(0, self._cursor - self._checkpoint_cursor),
                "checkpoint_dirty_age_ns": (
                    max(0, int((monotonic() - self._checkpoint_dirty_since) * 1e9))
                    if self._checkpoint_dirty_since is not None else 0
                ),
            })
        spool_state = self.spool.try_snapshot()
        with self._lock:
            if spool_state is not None:
                self._last_spool_snapshot = spool_state
            result["spool"] = dict(self._last_spool_snapshot)
        result["spool_snapshot_consistent"] = spool_state is not None
        # When I/O owns the spool lock, these bytes are last-known, not evidence
        # of current progress; health and recovery remain responsive.
        end = int(result["spool"].get("logical_end_offset", result["spool"].get("bytes", 0)))
        result["pending_bytes"] = max(
            0, end - int(result["checkpoint_offset"])
        )
        result["sqlite_pending_bytes"] = max(
            0, end - int(result["committed_offset"])
        )
        return result

    def close(self, timeout: float = 10.0) -> None:
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("spool recorder close timeout must be finite and positive")
        deadline = monotonic() + float(timeout)
        with self._append_condition:
            if self._closed:
                return
            self._closing = True
            self._append_condition.notify_all()
            while self._exclusive_append and self._append_in_flight:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("exclusive spool append did not drain before shutdown timeout")
                self._append_condition.wait(remaining)
        append_thread = self._append_thread
        if append_thread is not None:
            append_thread.join(timeout=max(0.0, deadline - monotonic()))
            if append_thread.is_alive():
                raise TimeoutError("spool append worker did not drain before shutdown timeout")
        watchdog = self._append_watchdog_thread
        if watchdog is not None:
            with self._append_condition:
                self._append_condition.notify_all()
            watchdog.join(timeout=max(0., deadline - monotonic()))
            if watchdog.is_alive():
                raise TimeoutError("append receipt watchdog did not retire before shutdown timeout")
        with self._append_condition:
            self._stop.set()
        self._wake.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=max(0.0, deadline - monotonic()))
            if thread.is_alive():
                raise TimeoutError("spool recorder did not drain before shutdown timeout")
        # Never close the owning journal while independent checkpoint I/O
        # may still reference its active shard. A timeout retains ownership
        # for a safe close retry.
        wal_thread = self._wal_checkpoint_thread
        if wal_thread is not None:
            wal_thread.join(timeout=max(0., deadline - monotonic()))
            if wal_thread.is_alive():
                raise TimeoutError("WAL checkpoint worker did not retire before shutdown timeout")
        checkpoint_thread = self._checkpoint_thread
        if checkpoint_thread is not None:
            checkpoint_thread.join(timeout=max(0., deadline - monotonic()))
            if checkpoint_thread.is_alive():
                raise TimeoutError("spool checkpoint worker did not retire before shutdown timeout")
        prefetch_thread = self._identity_prefetch_thread
        if prefetch_thread is not None:
            prefetch_thread.join(timeout=max(0., deadline - monotonic()))
            if prefetch_thread.is_alive():
                raise TimeoutError("receive identity prefetch did not retire before shutdown timeout")
        self.spool.close()
        with self._append_condition:
            self._closed = True
            self._append_condition.notify_all()
