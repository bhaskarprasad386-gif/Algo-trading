"""Exclusive spawned durable recorder for the dedicated feed owner.

The private pipe carries bounded batches and post-fsync ACKs, never broker
credentials/sockets. Only the child constructs the journal and spool lease.
No ambiguous request is retried automatically. A dead or timed-out child is
fenced, reaped, and reopened from the durable checkpoint before new admission.
"""
from __future__ import annotations

from collections import deque
from contextlib import contextmanager
from copy import deepcopy
import math
import logging
import multiprocessing as mp
import os
import pickle
from threading import Condition, Event, Lock, Thread
from time import monotonic, monotonic_ns, sleep, thread_time_ns
from typing import Any

from .contracts import InstrumentType, MarketDataRecord
from .shared_index_admission_continuation import (
    AdmissionTicket, CORE_ADMISSION_ENQUEUED_NS, MICROBATCH_DISPATCH, OPTIONS_BACKLOG, notify_admission_wakeups,
)
from .shared_index_spool_recorder import (
    SharedIndexSpoolRecorder, SpoolBackpressureError, SpoolRecorderError, _append_collector_needs_wake, _synchronous_lane_group_ready,
)

MAX_BATCH = 64
MAX_INFLIGHT_IPC_BATCHES = 4
MAX_COALESCED_APPEND_RECORDS = 256
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
STATUS_INTERVAL = .2
MAX_STATUS_DEFER_SECONDS = 1.0
# Fixed, bounded startup protocol. Progress never renews the absolute deadline
# or authorizes admission; only a validated ready sample does.
_STARTUP_STAGES = (
    "SPAWNING", "OPEN_REPOSITORY", "OPEN_CONSUMER_CHECKPOINTS",
    "OPEN_SEQUENCE_COORDINATOR", "SCAN_SEQUENCE_WATERMARKS",
    "INITIALIZE_REPLAY_ROSTER", "SCAN_RECEIVE_IDENTITIES",
    "OPEN_VALIDATE_SPOOL", "VALIDATE_SPOOL_CHECKPOINT", "SEED_RECEIVE_ALLOCATOR",
    "START_RECORDER", "INITIAL_STATUS", "READY",
)
# A single collection window per oldest request, not a second child-side
# wait. The pressured collector coalesces more records to amortize fsyncs.
IPC_APPEND_COLLECTION_SECONDS = .002
# Match the embedded recorder's bounded group-commit policy. Only a prior
# successfully acknowledged exchange can adjust collection for the next group.
IPC_PRESSURED_COLLECTION_SECONDS = SharedIndexSpoolRecorder.PRESSURED_APPEND_BATCH_WAIT_SECONDS
IPC_PRESSURE_ENTER_NS = SharedIndexSpoolRecorder.APPEND_PRESSURE_ENTER_NS
IPC_PRESSURE_EXIT_NS = SharedIndexSpoolRecorder.APPEND_PRESSURE_EXIT_NS
IPC_PRESSURE_EXIT_GROUPS = SharedIndexSpoolRecorder.APPEND_PRESSURE_EXIT_GROUPS
IPC_PRESSURED_READY_RECORDS = 32
# A core event that already waited one entire maximum optional collection
# window in the transport is overdue for grouping, not for durability.
IPC_URGENT_CORE_QUEUE_AGE_NS = int(IPC_PRESSURED_COLLECTION_SECONDS * 1e9)


class _IPCCollectionPressure:
    def __init__(self):
        self.active = False
        self.fast_groups = 0

    @property
    def window(self):
        return IPC_PRESSURED_COLLECTION_SECONDS if self.active else IPC_APPEND_COLLECTION_SECONDS

    def observe(self, elapsed_ns):
        if elapsed_ns >= IPC_PRESSURE_ENTER_NS:
            self.active = True
            self.fast_groups = 0
        elif self.active:
            if elapsed_ns <= IPC_PRESSURE_EXIT_NS:
                self.fast_groups += 1
                if self.fast_groups >= IPC_PRESSURE_EXIT_GROUPS:
                    self.active = False
                    self.fast_groups = 0
            else:
                self.fast_groups = 0


def _ipc_collection_deadline(oldest, window=IPC_APPEND_COLLECTION_SECONDS):
    """Original absolute collection cap; not a receipt deadline extension."""
    return min(oldest["enqueued_ns"] / 1e9 + window,
               oldest["deadline"])


def _ipc_dispatch_deadline(oldest, window=IPC_APPEND_COLLECTION_SECONDS):
    # Optional collection stops earlier when the receipt budget is small.
    return min(_ipc_collection_deadline(oldest, window),
               oldest["deadline"] - window)


def _ipc_collection_exit(pending_records, target, closing, now, oldest, window=IPC_APPEND_COLLECTION_SECONDS):
    if closing:
        return "closing"
    if pending_records >= target:
        return "ready"
    if now >= oldest["deadline"] - window:
        return "deadline_headroom"
    if now >= oldest["enqueued_ns"] / 1e9 + window:
        return "window_elapsed"
    return None


def _send(pipe, message) -> None:
    encoded = pickle.dumps(message, protocol=pickle.HIGHEST_PROTOCOL)
    if len(encoded) > MAX_MESSAGE_BYTES:
        raise ValueError("recorder IPC message exceeds bounded frame size")
    pipe.send_bytes(encoded)


def _receive(pipe):
    # Private, inherited, two-endpoint pipe between trusted processes only.
    # No network listener or externally supplied pickle is accepted.
    return pickle.loads(pipe.recv_bytes(MAX_MESSAGE_BYTES))


def _bind_parent_lifetime(parent_pid: int) -> None:
    if os.getppid() != parent_pid:
        raise RuntimeError("recorder parent retired before child startup")

    def watch_parent():
        # Linux PDEATHSIG follows the *spawning thread*, which may be a
        # short-lived recovery worker; monitor the actual process instead.
        # EOF also retires idle children. This covers a killed parent while
        # an IPC operation is blocked in storage I/O.
        while os.getppid() == parent_pid:
            sleep(.2)
        os._exit(137)

    Thread(target=watch_parent, name="recorder-parent-watchdog", daemon=True).start()


def _recorder_child(pipe, parent_pid: int, path: str, options: dict, checkpoint_delay_ms: float) -> None:
    journal = None
    try:
        _bind_parent_lifetime(parent_pid)
        startup_started = monotonic()
        logger = logging.getLogger(__name__)
        from .recorder_resource_policy import apply_recorder_resource_policy
        resource_policy = apply_recorder_resource_policy(
            live_only=options.get("_spool_live_only") is True, parent_pid=parent_pid,
        )
        if resource_policy["status"] not in {"APPLIED", "DISABLED"}:
            logger.warning("Recorder resource preference unavailable: %s", resource_policy)
        # Keep broker/parent scheduling unchanged. Storage workers created
        # below inherit only the child's relative CPU preference.
        from .shared_index_observation_journal import SharedIndexObservationJournal
        logger.warning("Recorder startup: initializing journal and durable spool")
        def progress(stage):
            _send(pipe, ("startup_stage", stage))

        journal = SharedIndexObservationJournal(path, **options, _startup_progress=progress)
        logger.warning("Recorder startup: journal initialized in %.3fs", monotonic() - startup_started)
        if checkpoint_delay_ms:
            # Synthetic benchmark injection only; not a production setting.
            recorder = journal._spool_recorder
            save = recorder._save_checkpoint
            def delayed_checkpoint(offset):
                sleep(checkpoint_delay_ms / 1000)
                return save(offset)
            recorder._save_checkpoint = delayed_checkpoint
        progress("START_RECORDER")
        journal.start()

        status_metrics = {f"status_sample_{measure}": 0 for measure in
                          ("count", "total_ns", "max_ns", "cpu_total_ns", "cpu_max_ns")}

        def status():
            started, cpu_started = monotonic_ns(), thread_time_ns()
            snapshot = journal.snapshot(include_consumer_checkpoints=False)
            manifest = journal.try_external_replay_manifest()
            elapsed = max(0, monotonic_ns() - started)
            cpu_elapsed = thread_time_ns() - cpu_started
            status_metrics["status_sample_cpu_total_ns"] += cpu_elapsed
            status_metrics["status_sample_cpu_max_ns"] = max(status_metrics["status_sample_cpu_max_ns"], cpu_elapsed)
            status_metrics["status_sample_count"] += 1
            status_metrics["status_sample_total_ns"] += elapsed
            status_metrics["status_sample_max_ns"] = max(status_metrics["status_sample_max_ns"], elapsed)
            snapshot["recorder"].update(status_metrics)
            snapshot["recorder"]["resource_policy"] = resource_policy
            return snapshot, manifest

        progress("INITIAL_STATUS")
        _send(pipe, ("ready", status()))
        logger.warning("Recorder startup: READY sent in %.3fs", monotonic() - startup_started)
        last_status = monotonic()
        deferred_command = None
        while True:
            if deferred_command is not None:
                command, data = deferred_command
                deferred_command = None
            else:
                command, data = _receive(pipe)
            if command == "close":
                # The parent owns the shutdown deadline; historical drainage
                # must not silently fall back to the journal's 10s default.
                if type(data) not in (float, int) or not math.isfinite(data) or data <= 0:
                    raise ValueError("invalid recorder close budget")
                journal.close(timeout=data)
                journal = None
                _send(pipe, ("closed", None))
                return
            if command == "status":
                _send(pipe, ("status", status()))
                last_status = monotonic()
                continue
            if command not in ("append", "append_dicts") or not isinstance(data, tuple) or not 1 <= len(data) <= MAX_BATCH:
                raise ValueError("invalid recorder IPC command")
            expected_type = MarketDataRecord if command == "append" else dict
            if any(not isinstance(record, expected_type) for record in data):
                raise TypeError("invalid recorder IPC record")
            ack_counts = [len(data)]
            combined = list(data)
            # Drain already-queued append commands from the pipe without waiting,
            # up to MAX_COALESCED_APPEND_RECORDS, to amortize fsync under backlog.
            while len(combined) + MAX_BATCH <= MAX_COALESCED_APPEND_RECORDS and pipe.poll(0):
                next_command, next_data = _receive(pipe)
                if next_command != command:
                    deferred_command = (next_command, next_data)
                    break
                if not isinstance(next_data, tuple) or not 1 <= len(next_data) <= MAX_BATCH:
                    raise ValueError("invalid recorder IPC command")
                if any(not isinstance(record, expected_type) for record in next_data):
                    raise TypeError("invalid recorder IPC record")
                ack_counts.append(len(next_data))
                combined.extend(next_data)
            # The entire group is validated before submission. A response is
            # sent only after the original spool fsync fence acknowledges it.
            if command == "append_dicts":
                journal._admit_spool_dicts(tuple(combined))
            elif len(ack_counts) == 1:
                journal.admit_spool_batch(data)
            else:
                journal._admit_coalesced_spool_batches(tuple(combined))
            now = monotonic()
            emit_status = (
                (deferred_command is None and not pipe.poll(0) and now - last_status >= STATUS_INTERVAL)
                or (now - last_status >= MAX_STATUS_DEFER_SECONDS)
            )
            for idx, count in enumerate(ack_counts):
                if emit_status and idx == len(ack_counts) - 1:
                    # Publish the completed fsync receipt before diagnostic work.
                    # The parent drains the following status before sending any
                    # new command, so a failed sample still fences later admission.
                    _send(pipe, ("ack_status_pending", (count, None)))
                    _send(pipe, ("status", status()))
                    last_status = monotonic()
                else:
                    _send(pipe, ("ack", (count, None)))
    except (EOFError, BrokenPipeError):
        pass
    except BaseException as exc:
        try:
            _send(pipe, ("error", f"{type(exc).__name__}: {exc}"[:300]))
        except Exception:
            pass
    finally:
        pipe.close()
        if journal is not None:
            journal.close()


class SharedIndexRecorderProcess:
    """Bounded ticket API over one IPC owner thread and one spawned child.

    This is the data-only feed-owner journal interface (including explicit
    embedded live-only mode). It deliberately has
    no synchronous SQLite replay/write or scanner/checkpoint APIs in the
    parent; independent consumers use the committed-prefix external reader.
    """

    def __init__(self, path: str, *, spool_path: str, ipc_capacity: int = 4096,
                 ack_timeout_seconds: float = 10., startup_timeout_seconds: float = 30.,
                 checkpoint_delay_ms: float = 0., live_only: bool = False, _child_target=_recorder_child,
                 **journal_options: Any):
        if not spool_path or not path:
            raise ValueError("recorder requires journal and spool paths")
        if type(ipc_capacity) is not int or not 1 <= ipc_capacity <= 4096:
            raise ValueError("recorder IPC capacity must be between 1 and 4096")
        for value in (ack_timeout_seconds, startup_timeout_seconds):
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError("recorder deadlines must be finite and positive")
        if not math.isfinite(checkpoint_delay_ms) or not 0 <= checkpoint_delay_ms <= 100:
            raise ValueError("invalid benchmark checkpoint delay")
        # The embedded live owner has no historical replay consumers. Permit
        # this explicit mode without enabling external manifests or changing
        # the existing spool format. Dedicated shadow qualification is unchanged.
        external_replay = journal_options.get("external_replay_enabled", not live_only)
        if type(live_only) is not bool or type(external_replay) is not bool:
            raise ValueError("recorder modes must be boolean")
        if live_only and (external_replay or journal_options.get("spool_segmented", False)):
            raise ValueError("live-only recorder cannot enable external replay or segmented migration")
        if not live_only and not external_replay:
            raise ValueError("isolated recorder requires external replay or explicit live-only mode")
        self._live_only = live_only
        self._path = str(path)
        self._options = {
            **journal_options, "spool_path": str(spool_path),
            "spool_append_batch_wait_seconds": 0.,
            # A single serial IPC child already owns the group; do not pay
            # another supervisor queue and per-record Event handoff.
            "_spool_exclusive_append": True,
            "_spool_live_only": live_only,
            "external_replay_enabled": external_replay,
        }
        self._capacity = ipc_capacity
        self._ready_group_target = min(SharedIndexSpoolRecorder.APPEND_READY_GROUP_SIZE, ipc_capacity)
        self._collection_pressure = _IPCCollectionPressure()
        self._ack_timeout = float(ack_timeout_seconds)
        self._startup_timeout = float(startup_timeout_seconds)
        self._checkpoint_delay_ms = float(checkpoint_delay_ms)
        self._child_target = _child_target
        self._lifecycle = Lock()
        # Scheduling must never acquire the lifecycle lock held by a slow
        # child startup. This lock protects only the worker reference.
        self._background_start_lock = Lock()
        self._background_start_thread: Thread | None = None
        self._condition = Condition()
        self._pending = deque()
        self._active = []
        self._active_batches = deque()
        self._exchange_head = None
        self._pending_records = self._active_records = 0
        self._process = None
        self._io = None
        self._watchdog = None
        self._watchdog_stop = Event()
        self._pipe = None
        self._ready = Event()
        self._closing = False
        self._close_deadline = None
        self._closed = False
        self._failed = None
        self._snapshot = {}
        self._manifest = None
        self._last_reply = 0.
        self._last_status_reply = None
        self._ipc_phase = "NOT_STARTED"
        self._startup_started_ns = None
        self._startup_finished_ms = None
        self._startup_stage = None
        self._startup_stages_ms = {}
        self._last_fence_evidence = None
        self._generation = 0
        self._fault_wakeups = []
        self._fault_dispatches_inflight = 0
        self._metrics = {
            "ipc_fault_wakeup_batches": 0, "ipc_fault_wakeup_callbacks": 0,
            "ipc_fault_wakeup_errors": 0, "ipc_recovery_attempts": 0,
            "ipc_recovery_successes": 0, "ipc_recovery_failures": 0,
            "ipc_recovery_total_ns": 0, "ipc_recovery_max_ns": 0,
            "ipc_admitted": 0, "ipc_acked": 0, "ipc_rejected": 0,
            "ipc_cancelled_before_send": 0, "ipc_uncertain": 0,
            "ipc_batches": 0, "ipc_max_batch": 0, "ipc_queue_highwater": 0,
            "ipc_ack_timeouts": 0,
            "ipc_watchdog_wakes": 0, "ipc_watchdog_max_lateness_ns": 0,
            "ipc_submission_groups": 0, "ipc_max_submission_group": 0,
            "ipc_collection_exit_ready": 0, "ipc_collection_exit_closing": 0,
            "ipc_collection_exit_deadline_headroom": 0,
            "ipc_collection_exit_window_elapsed": 0,
            "ipc_group_capacity_unused_records": 0,
            "ipc_group_boundary_limited_batches": 0,
            "ipc_pressured_collection_batches": 0,
            "ipc_pressured_collection_records": 0,
            "ipc_urgent_core_groups": 0,
            "ipc_urgent_core_flush_batches": 0,
        }
        for phase in ("queue_wait", "send", "receive", "receipt_resolution", "receipt_notification",
                      "collection_wait", "post_ack_status_wait", "idle_status_exchange"):
            for measure in ("count", "total_ns", "max_ns"):
                self._metrics[f"ipc_{phase}_{measure}"] = 0
            if phase != "queue_wait":
                for measure in ("cpu_total_ns", "cpu_max_ns"):
                    self._metrics[f"ipc_{phase}_{measure}"] = 0

        self._ipc_rtt_samples_ns: deque[int] = deque(maxlen=512)
        self._ipc_queue_wait_samples_ns: deque[int] = deque(maxlen=512)

    @staticmethod
    def _percentile_ms(samples: deque[int], percentile: float) -> float:
        if not samples:
            return 0.0
        ordered = sorted(samples)
        index = min(len(ordered) - 1, max(0, int(math.ceil((percentile / 100.0) * len(ordered))) - 1))
        return round(ordered[index] / 1_000_000.0, 3)

    def _observe_ipc_locked(self, phase, duration_ns, *, count=1, maximum_ns=None, cpu_ns=None):
        self._metrics[f"ipc_{phase}_count"] += count
        self._metrics[f"ipc_{phase}_total_ns"] += duration_ns
        self._metrics[f"ipc_{phase}_max_ns"] = max(
            self._metrics[f"ipc_{phase}_max_ns"], duration_ns if maximum_ns is None else maximum_ns)
        if cpu_ns is not None:
            self._metrics[f"ipc_{phase}_cpu_total_ns"] += cpu_ns
            self._metrics[f"ipc_{phase}_cpu_max_ns"] = max(self._metrics[f"ipc_{phase}_cpu_max_ns"], cpu_ns)

    @contextmanager
    def _receipt_guard(self):
        """Release the receipt lock before dispatching a fault's wakeups.

        Settle all receipts first, even if one scheduler is slow or broken.
        A replacement process cannot overlap outstanding old notifications.
        """
        wakeups = None
        try:
            with self._condition:
                try:
                    yield
                finally:
                    if self._fault_wakeups:
                        wakeups, self._fault_wakeups = self._fault_wakeups, []
                        self._fault_dispatches_inflight += 1
        finally:
            if wakeups:
                failed = False
                try:
                    notify_admission_wakeups(wakeups)
                except BaseException:
                    # Preserve the original recorder fence, not a secondary
                    # scheduler exception. Every independent wakeup is tried.
                    failed = True
                finally:
                    with self._condition:
                        self._metrics["ipc_fault_wakeup_batches"] += 1
                        self._metrics["ipc_fault_wakeup_callbacks"] += len(wakeups)
                        self._metrics["ipc_fault_wakeup_errors"] += int(failed)
                        self._fault_dispatches_inflight -= 1
                        self._condition.notify_all()


    def _fence_locked(self, error: str) -> None:
        if self._failed is None:
            self._failed = error[:300]
            if self._startup_finished_ms is None:
                self._startup_finished_ms = self._startup_elapsed_ms_locked()
            now_ns = monotonic_ns()
            def age_ms(requests):
                return (round(max(0, now_ns - min(item["enqueued_ns"] for item in requests)) / 1e6, 3)
                        if requests else None)
            # Capture bounded metadata before fencing clears the queues. No
            # disk read, broker payload, traceback or unbounded history.
            self._last_fence_evidence = {
                "reason": self._failed, "generation": self._generation,
                "ipc_phase": self._ipc_phase,
                "startup_stage": self._startup_stage,
                "startup_stages_ms": dict(self._startup_stages_ms),
                "startup_elapsed_ms": self._startup_elapsed_ms_locked(),
                "pending_records": self._pending_records, "active_records": self._active_records,
                "oldest_pending_age_ms": age_ms(self._pending),
                "oldest_active_age_ms": age_ms(self._active),
                "last_reply_age_ms": (round(max(0., monotonic() - self._last_reply) * 1000, 3)
                                      if self._last_reply else None),
                "ack_timeout_seconds": self._ack_timeout,
                "last_observed_receive_max_ms": round(self._metrics["ipc_receive_max_ns"] / 1e6, 3),
                "last_observed_status_sample_max_ms": round(
                    self._snapshot.get("recorder", {}).get("status_sample_max_ns", 0) / 1e6, 3),
            }
            self._manifest = None
            self._metrics["ipc_cancelled_before_send"] += self._pending_records
            self._metrics["ipc_uncertain"] += self._active_records
            # Terminalize the entire FIFO before dispatching any scheduler work.
            for request in (*self._active, *self._pending):
                wakeup = request["ticket"]._settle(SpoolRecorderError(self._failed))
                if wakeup is not None:
                    self._fault_wakeups.append(wakeup)
            self._pending.clear()
            self._active = []
            self._active_batches.clear()
            self._exchange_head = None
            self._pending_records = self._active_records = 0
        self._ready.set()
        self._watchdog_stop.set()
        self._condition.notify_all()

    def _oldest_outstanding_locked(self):
        # While the exchange is active the pre-claim head is still outstanding,
        # even if promotion left it pending or moved it behind a core group.
        if self._active:
            return self._exchange_head if self._exchange_head is not None else self._active[0]
        return self._pending[0] if self._pending else None

    def _check_locked(self, *, check_process: bool = True) -> None:
        if self._failed is None and self._process is not None:
            if check_process and not self._closing and self._process.pid is not None and not self._process.is_alive():
                self._fence_locked("durable recorder process exited")
                return
            oldest = self._oldest_outstanding_locked()
            now = monotonic()
            if oldest is not None and now >= oldest["deadline"]:
                self._metrics["ipc_ack_timeouts"] += 1
                self._fence_locked("durable recorder ACK deadline exceeded")
            elif oldest is None and not self._closing and self._last_reply and now >= self._last_reply + self._ack_timeout:
                self._fence_locked("durable recorder response deadline exceeded")

    def _watch_deadlines(self) -> None:
        # Startup already has its own deadline; ready is also set on fencing.
        self._ready.wait()
        scheduled_deadline = None
        while not self._watchdog_stop.is_set():
            with self._receipt_guard():
                if scheduled_deadline is not None:
                    self._metrics["ipc_watchdog_wakes"] += 1
                    self._metrics["ipc_watchdog_max_lateness_ns"] = max(
                        self._metrics["ipc_watchdog_max_lateness_ns"],
                        int(max(0., monotonic() - scheduled_deadline) * 1e9))
                if self._failed or (self._closing and not self._pending and not self._active):
                    return
                self._check_locked(check_process=False)
                if self._failed:
                    return
                oldest = self._oldest_outstanding_locked()
                deadline = oldest["deadline"] if oldest is not None else self._last_reply + self._ack_timeout
                # All receipt deadlines share the fixed timeout and are assigned
                # in FIFO admission order under this lock. Resolving a batch or
                # receiving a heartbeat can only move the next deadline later.
                # A new admission into an idle queue also has a deadline no
                # earlier than the previous reply's deadline. Thus a sleeping
                # watchdog may wake early, never late due to a newer admission.
                # Fencing/retirement interrupts the wait without per-tick wakes.
                scheduled_deadline = deadline
                remaining = max(0., deadline - monotonic())
            if self._watchdog_stop.wait(remaining):
                return

    def _apply_status_locked(self, sample) -> None:
        snapshot, manifest = sample
        if (not isinstance(snapshot, dict) or not isinstance(snapshot.get("recorder"), dict)
                or (manifest is not None and not isinstance(manifest, dict))):
            raise RuntimeError("invalid durable recorder status")
        self._snapshot = snapshot
        self._manifest = manifest
        self._last_status_reply = monotonic()
        if snapshot["recorder"].get("failed") or snapshot["recorder"].get("running") is not True:
            self._fence_locked(str(snapshot["recorder"].get("error") or "child recorder not running"))

    def _exchange(self, command, data):
        started, cpu_started = monotonic_ns(), thread_time_ns()
        _send(self._pipe, (command, data))
        sent, cpu_sent = monotonic_ns(), thread_time_ns()
        response, payload = _receive(self._pipe)
        received, cpu_received = monotonic_ns(), thread_time_ns()
        if response == "error":
            raise SpoolRecorderError(str(payload))
        return response, payload, sent - started, received - sent, cpu_sent - cpu_started, cpu_received - cpu_sent

    @staticmethod
    def _has_core_records(records):
        return any(record.instrument_type in (InstrumentType.INDEX, InstrumentType.FUTURE)
                   for record in records)

    def _effective_collection_window_locked(self):
        # An aged core-only claim should leave immediately when healthy.
        # Do not force a stream of undersized fsyncs merely because every
        # core key is catching up. Mixed cohorts, and pressure in either
        # synchronous or continuation mode, keep the existing short
        # absolute window. It is anchored to the oldest IPC enqueue, so an
        # already-aged group never waits anew and no ACK deadline changes.
        if any(item.get("urgent_core", False) for item in self._pending):
            mixed = any(not self._group_is_core(item) for item in self._pending)
            if self._collection_pressure.active or mixed:
                return IPC_APPEND_COLLECTION_SECONDS
            return 0.
        # Only same-key microbatch workers can recover multiple arrivals
        # per ACK. Use the existing 8ms absolute cap for their fresh groups.
        # A mixed cohort must still honor the shorter single-event window.
        if self._pending and all(item.get("microbatch") for item in self._pending):
            # A microbatch that has already waited the pressured collection
            # window must be dispatched without another optional delay.
            # This bounds queue residence without changing ACK durability.
            oldest_ns = min(item["enqueued_ns"] for item in self._pending)
            if monotonic_ns() - oldest_ns >= IPC_URGENT_CORE_QUEUE_AGE_NS:
                return 0.
            return IPC_PRESSURED_COLLECTION_SECONDS
        # Under measured storage pressure, nonblocking continuation core
        # arrivals share the 8ms pressured collection window so mixed ingress
        # does not fracture into 2ms undersized fsyncs. Synchronous cohorts
        # (where workers block per receipt), urgent_core, and delayed_option
        # still shorten the window to 2ms.
        if self._collection_pressure.active and any(
                item.get("delayed_option")
                or (item.get("synchronous") and (item.get("is_core") or self._has_core_records(item["records"])))
                for item in self._pending):
            return IPC_APPEND_COLLECTION_SECONDS
        return self._collection_pressure.window

    def _effective_ready_target_locked(self):
        count = self._pending_records
        base = self._ready_group_target
        if (self._pending and self._pending[0].get("microbatch")
                and (count >= IPC_PRESSURED_READY_RECORDS or all(
                    item.get("microbatch") for item in self._pending))):
            return min(IPC_PRESSURED_READY_RECORDS, self._capacity, MAX_BATCH)
        if not self._collection_pressure.active and count >= base:
            return base
        pressured_target = min(IPC_PRESSURED_READY_RECORDS, self._capacity, MAX_BATCH)
        synchronous = all(item.get("synchronous") for item in self._pending)
        if not synchronous:
            return max(base, pressured_target) if self._collection_pressure.active else base
        # Synchronous workers can offer 32 options + 4 core claims. Choose
        # their target before the asynchronous 32-record threshold, otherwise
        # a mixed synchronous cohort is split at 32 into another fsync.
        target = (min(SharedIndexSpoolRecorder.PRESSURED_APPEND_READY_GROUP_SIZE,
                      self._capacity, MAX_BATCH)
                  if self._collection_pressure.active else base)
        if count >= target or count < 4:
            return target
        if (self._collection_pressure.active
                and count < SharedIndexSpoolRecorder.PRESSURED_APPEND_READY_GROUP_SIZE - 4
                and self._pending[-1]["records"][-1].instrument_type == InstrumentType.OPTION):
            return target
        if _synchronous_lane_group_ready(
            ((record.instrument_type.value, record.instrument.exchange,
              record.instrument.segment, record.instrument.token)
             for item in self._pending for record in item["records"]),
            pressured=self._collection_pressure.active,
        ):
            # Full options cohort flushes without waiting for core that may
            # not be active; preserve the absolute oldest-request deadline.
            return count
        return target

    def _group_is_core(self, item):
        if "is_core" in item:
            return item["is_core"]
        return self._has_core_records(item["records"])

    def _claim_ipc_batch_locked(self):
        """Promote a FIFO core prefix while preserving whole receipt groups."""
        claimed_ns = monotonic_ns()
        head = self._pending[0] if self._pending else None
        batch = []
        count = 0
        if head is not None and not self._group_is_core(head):
            # Reserve half for options. After 150ms reserve enough for an
            # oversized head as well, so fresh core bursts cannot pin it.
            budget = MAX_BATCH // 2
            if claimed_ns - head["enqueued_ns"] >= 150_000_000:
                budget = min(budget, MAX_BATCH - len(head["records"]))
            for item in self._pending:
                if count >= budget:
                    break
                if not self._group_is_core(item):
                    continue
                size = len(item["records"])
                if count + size > budget or any(
                    row.instrument_type == InstrumentType.OPTION for row in item["records"]
                ):
                    # A mixed group can share a key with an earlier option.
                    break
                batch.append(item)
                count += size

        if batch:
            promoted = len(batch)
            removed = 0
            retained = deque()
            options_blocked = False
            while self._pending:
                item = self._pending.popleft()
                if removed < promoted and item is batch[removed]:
                    removed += 1
                elif self._group_is_core(item):
                    retained.append(item)
                    if any(row.instrument_type == InstrumentType.OPTION for row in item["records"]):
                        options_blocked = True
                elif not options_blocked and count + len(item["records"]) <= MAX_BATCH:
                    batch.append(item)
                    count += len(item["records"])
                else:
                    retained.append(item)
                    options_blocked = True
                if removed == promoted and (options_blocked or count == MAX_BATCH):
                    break
            self._pending.extendleft(reversed(retained))
        else:
            while self._pending:
                size = len(self._pending[0]["records"])
                if count + size > MAX_BATCH:
                    break
                batch.append(self._pending.popleft())
                count += size
        records = []
        weighted_wait = max_wait = 0
        for item in batch:
            records.extend(item["records"])
            wait = max(0, claimed_ns - item["enqueued_ns"])
            weighted_wait += wait * len(item["records"])
            max_wait = max(max_wait, wait)
        if not batch:
            raise RuntimeError("recorder cannot claim pending submission group")
        self._metrics["ipc_group_capacity_unused_records"] += MAX_BATCH - count
        if self._pending and count < MAX_BATCH:
            # A whole following group did not fit; do not fragment it to
            # make utilization look better.
            self._metrics["ipc_group_boundary_limited_batches"] += 1
        if self._exchange_head is None:
            self._exchange_head = head
        self._active.extend(batch)
        self._pending_records -= count
        self._active_records += count
        self._observe_ipc_locked("queue_wait", weighted_wait,
                                 count=count, maximum_ns=max_wait)
        self._ipc_queue_wait_samples_ns.append(max_wait)
        return batch, tuple(records)

    def _startup_elapsed_ms_locked(self):
        if self._startup_started_ns is None:
            return None
        if self._startup_finished_ms is not None:
            return self._startup_finished_ms
        return round(max(0, monotonic_ns() - self._startup_started_ns) / 1e6, 3)

    def _record_startup_stage_locked(self, stage):
        if (not isinstance(stage, str) or stage not in _STARTUP_STAGES
                or _STARTUP_STAGES.index(stage) <= _STARTUP_STAGES.index(self._startup_stage)):
            raise SpoolRecorderError("invalid durable recorder startup stage")
        elapsed = self._startup_elapsed_ms_locked()
        self._startup_stage = stage
        self._startup_stages_ms[stage] = elapsed
        if stage == "READY":
            self._startup_finished_ms = elapsed

    def _run_ipc(self) -> None:
        try:
            kind, sample = _receive(self._pipe)
            while kind == "startup_stage":
                with self._receipt_guard():
                    if self._failed:
                        return
                    if sample == "READY":
                        raise SpoolRecorderError("startup progress cannot authorize readiness")
                    self._record_startup_stage_locked(sample)
                kind, sample = _receive(self._pipe)
            if kind != "ready":
                raise SpoolRecorderError(str(sample))
            with self._receipt_guard():
                if self._failed:
                    return
                self._last_reply = monotonic()
                self._apply_status_locked(sample)
                if not self._failed:
                    self._record_startup_stage_locked("READY")
                self._ready.set()
            while True:
                to_send = []
                single_command = None
                single_data = None
                with self._receipt_guard():
                    if not self._pending and not self._active_batches and not self._closing and not self._failed:
                        # Ignore spurious notifications without extending the
                        # original bounded heartbeat deadline.
                        self._condition.wait_for(
                            lambda: bool(self._pending) or self._closing or self._failed is not None,
                            timeout=min(STATUS_INTERVAL, self._ack_timeout / 4),
                        )
                    if self._failed:
                        return
                    if self._pending and not self._active_batches:
                        # Collect at most 2ms normally or 8ms after slow
                        # durable exchanges, anchored to the oldest enqueue, leaving
                        # dispatch headroom before its existing ACK deadline.
                        # The ready threshold releases immediately; an aged
                        # backlog never re-waits.
                        # The child does not add a second collection window.
                        oldest = self._pending[0]
                        window = self._effective_collection_window_locked()
                        deadline = _ipc_dispatch_deadline(oldest, window)
                        if self._pending_records < self._effective_ready_target_locked() and not self._closing and not self._failed:
                            remaining = deadline - monotonic()
                            if remaining > 0:
                                collect_started, collect_cpu = monotonic_ns(), thread_time_ns()
                                while remaining > 0 and self._pending_records < self._effective_ready_target_locked() and not self._closing and not self._failed:
                                    self._condition.wait(remaining)
                                    # A newly queued core record may shorten
                                    # the oldest group's collection budget;
                                    # never extend it or its receipt deadline.
                                    window = min(window, self._effective_collection_window_locked())
                                    deadline = min(deadline, _ipc_dispatch_deadline(oldest, window))
                                    remaining = deadline - monotonic()
                                self._observe_ipc_locked("collection_wait", monotonic_ns() - collect_started,
                                                         cpu_ns=thread_time_ns() - collect_cpu)
                        # A descheduled collector must not knowingly send work
                        # whose receipt expired during the collection window.
                        self._check_locked(check_process=False)
                        if self._failed:
                            return
                        # Never split a submitted group across IPC/fsync ACKs.
                        # A group counts by records, not request objects.
                        exit_reason = _ipc_collection_exit(
                            self._pending_records, self._effective_ready_target_locked(),
                            self._closing, monotonic(), oldest, window)
                        # A successful collection ends on one of these bounded
                        # predicates. Fail closed if a future scheduler change
                        # accidentally bypasses them.
                        if exit_reason is None:
                            raise RuntimeError("recorder collector exited before readiness")
                        self._metrics[f"ipc_collection_exit_{exit_reason}"] += 1
                        if any(item.get("urgent_core", False) for item in self._pending):
                            self._metrics["ipc_urgent_core_flush_batches"] += 1
                        batch, data = self._claim_ipc_batch_locked()
                        if self._collection_pressure.active:
                            self._metrics["ipc_pressured_collection_batches"] += 1
                            self._metrics["ipc_pressured_collection_records"] += len(data)
                        entry = [batch, len(data), 0, 0, 0]
                        self._active_batches.append(entry)
                        to_send.append((entry, data))
                    while self._pending and len(self._active_batches) < MAX_INFLIGHT_IPC_BATCHES and not self._failed:
                        self._check_locked(check_process=False)
                        if self._failed:
                            return
                        oldest = self._pending[0]
                        window = self._effective_collection_window_locked()
                        exit_reason = _ipc_collection_exit(
                            self._pending_records, MAX_BATCH, self._closing, monotonic(), oldest, window)
                        if exit_reason is None:
                            break
                        self._metrics[f"ipc_collection_exit_{exit_reason}"] += 1
                        if any(item.get("urgent_core", False) for item in self._pending):
                            self._metrics["ipc_urgent_core_flush_batches"] += 1
                        batch, data = self._claim_ipc_batch_locked()
                        if self._collection_pressure.active:
                            self._metrics["ipc_pressured_collection_batches"] += 1
                            self._metrics["ipc_pressured_collection_records"] += len(data)
                        entry = [batch, len(data), 0, 0, 0]
                        self._active_batches.append(entry)
                        to_send.append((entry, data))
                    if not to_send and not self._active_batches:
                        single_command = "close" if self._closing else "status"
                        # Reserve time for child retirement and fault settlement.
                        single_data = (self._close_deadline - monotonic()
                                       if single_command == "close" else None)
                        if single_command == "close" and single_data <= 0:
                            raise TimeoutError("recorder close deadline exceeded")
                        self._ipc_phase = single_command.upper() + "_EXCHANGE"
                    else:
                        self._ipc_phase = "APPEND_EXCHANGE"
                if single_command is not None:
                    kind, result, send_ns, receive_ns, send_cpu, receive_cpu = self._exchange(single_command, single_data)
                    with self._receipt_guard():
                        self._check_locked(check_process=False)
                        if self._failed:
                            return
                        self._last_reply = monotonic()
                        self._ipc_phase = "RESOLVING_" + single_command.upper()
                        if single_command == "status":
                            self._observe_ipc_locked("idle_status_exchange", send_ns + receive_ns,
                                                     cpu_ns=send_cpu + receive_cpu)
                            if kind != "status":
                                raise RuntimeError("invalid recorder status response")
                            self._apply_status_locked(result)
                        else:
                            if kind != "closed" or result is not None:
                                raise RuntimeError("recorder close was not acknowledged")
                            self._manifest = None
                            return
                        if not self._failed:
                            self._ipc_phase = "IDLE"
                    continue
                use_dicts = self._child_target is _recorder_child
                for entry, data in to_send:
                    started, cpu_started = monotonic_ns(), thread_time_ns()
                    if use_dicts:
                        _send(self._pipe, ("append_dicts", tuple(record.as_dict() for record in data)))
                    else:
                        _send(self._pipe, ("append", data))
                    sent, cpu_sent = monotonic_ns(), thread_time_ns()
                    entry[2] = sent - started
                    entry[3] = cpu_sent - cpu_started
                    entry[4] = sent
                    with self._receipt_guard():
                        if self._failed:
                            return
                        self._observe_ipc_locked("send", entry[2], cpu_ns=entry[3])
                recv_started, recv_cpu_started = monotonic_ns(), thread_time_ns()
                kind, result = _receive(self._pipe)
                received, recv_cpu = monotonic_ns(), thread_time_ns()
                if kind == "error":
                    raise SpoolRecorderError(str(result))
                receive_ns = received - recv_started
                receive_cpu = recv_cpu - recv_cpu_started
                wakeups = []
                status_pending = kind == "ack_status_pending"
                try:
                    with self._receipt_guard():
                        self._observe_ipc_locked("receive", receive_ns, cpu_ns=receive_cpu)
                        self._check_locked(check_process=False)
                        if self._failed:
                            # Timeout already fenced all callers: a late fsync
                            # remains on disk, never turns into a live ACK.
                            return
                        batch, data_len, send_ns, send_cpu, sent_ns = self._active_batches.popleft()
                        self._last_reply = monotonic()
                        self._ipc_phase = "RESOLVING_APPEND"
                        if (kind not in ("ack", "ack_status_pending") or not isinstance(result, tuple)
                                or len(result) != 2 or type(result[0]) is not int or result[0] != data_len
                                or (status_pending and result[1] is not None)):
                            raise RuntimeError("incomplete durable recorder ACK")
                        rtt_ns = max(0, received - sent_ns) + send_ns
                        # Wall exchange time includes durable fsync and
                        # scheduling/IPC contention, not causal disk attribution.
                        # Do not modify any outstanding receipt deadline.
                        self._collection_pressure.observe(rtt_ns)
                        self._ipc_rtt_samples_ns.append(rtt_ns)
                        self._metrics["ipc_acked"] += data_len
                        self._metrics["ipc_batches"] += 1
                        self._metrics["ipc_max_batch"] = max(self._metrics["ipc_max_batch"], data_len)
                        del self._active[:len(batch)]
                        self._active_records -= data_len
                        self._exchange_head = self._active[0] if self._active else None
                        resolve_started, resolve_cpu = monotonic_ns(), thread_time_ns()
                        for request in batch:
                            wakeup = request["ticket"]._settle()
                            if wakeup is not None:
                                wakeups.append(wakeup)
                        self._observe_ipc_locked("receipt_resolution", monotonic_ns() - resolve_started,
                                                 cpu_ns=thread_time_ns() - resolve_cpu)
                        if result[1] is not None:
                            self._apply_status_locked(result[1])
                finally:
                    # A confirmed receipt is terminal before releasing the lock.
                    # Always dispatch settled wakeups, even if an accompanying
                    # status sample is malformed and forces a recorder fence.
                    if wakeups:
                        notify_started, notify_cpu = monotonic_ns(), thread_time_ns()
                        notify_admission_wakeups(wakeups)
                        with self._condition:
                            self._observe_ipc_locked("receipt_notification", monotonic_ns() - notify_started,
                                                     cpu_ns=thread_time_ns() - notify_cpu)
                    with self._condition:
                        if not self._failed:
                            self._ipc_phase = "POST_ACK_STATUS" if status_pending else "IDLE"
                if status_pending:
                    # Receipts are terminal and lane notifications dispatched.
                    # No condition lock is held while waiting for diagnostics.
                    # Do not issue another command or revive a fenced manifest.
                    status_started, status_cpu = monotonic_ns(), thread_time_ns()
                    try:
                        kind, sample = _receive(self._pipe)
                    finally:
                        elapsed, cpu_elapsed = monotonic_ns() - status_started, thread_time_ns() - status_cpu
                        with self._condition:
                            self._observe_ipc_locked("post_ack_status_wait", elapsed, cpu_ns=cpu_elapsed)
                    with self._receipt_guard():
                        self._check_locked(check_process=False)
                        if self._failed:
                            return
                        if kind == "error":
                            raise SpoolRecorderError(str(sample))
                        if kind != "status":
                            raise RuntimeError("invalid recorder post-ACK status response")
                        self._last_reply = monotonic()
                        self._apply_status_locked(sample)
                        if not self._failed:
                            self._ipc_phase = "IDLE"
        except BaseException as exc:
            with self._receipt_guard():
                self._fence_locked(f"{type(exc).__name__}: {exc}")
        finally:
            self._pipe.close()

    def _start_locked(self, deadline: float) -> None:
        if self._closing or self._closed:
            raise RuntimeError("durable recorder process is closing or closed")
        ctx = mp.get_context("spawn")
        parent, child = ctx.Pipe(duplex=True)
        process = ctx.Process(target=self._child_target, args=(
            child, os.getpid(), self._path, self._options, self._checkpoint_delay_ms,
        ), name="shared-index-durable-recorder", daemon=True)
        with self._condition:
            self._ready.clear()
            self._watchdog_stop.clear()
            self._failed = None
            self._snapshot = {}
            self._manifest = None
            self._last_reply = 0.
            self._last_status_reply = None
            self._ipc_phase = "STARTING"
            self._startup_started_ns = monotonic_ns()
            self._startup_finished_ms = None
            self._startup_stage = "SPAWNING"
            self._startup_stages_ms = {"SPAWNING": 0.0}
            self._pipe = parent
            self._process = process
            self._generation += 1
            self._collection_pressure = _IPCCollectionPressure()
        try:
            process.start()
        except BaseException:
            parent.close()
            with self._receipt_guard():
                self._process = None
                self._fence_locked("could not spawn durable recorder")
            raise
        finally:
            child.close()
        self._io = Thread(target=self._run_ipc, name="shared-index-recorder-ipc", daemon=True)
        try:
            self._io.start()
            self._watchdog = Thread(target=self._watch_deadlines, name="shared-index-recorder-deadlines", daemon=True)
            self._watchdog.start()
        except BaseException:
            with self._receipt_guard():
                self._fence_locked("could not start recorder IPC owner")
            process.kill()
            if self._io.ident is None:
                parent.close()
            self._retire_locked(deadline, force=True)
            raise
        # Reserve a small part of startup budget for retiring an unready child.
        remaining = max(0, deadline - monotonic())
        if not self._ready.wait(max(0, remaining - min(.5, remaining / 5))):
            with self._receipt_guard():
                self._fence_locked(
                    f"durable recorder startup deadline exceeded at {self._startup_stage}"
                )
        with self._condition:
            error = self._failed
        if error:
            self._retire_locked(deadline, force=True)
            raise SpoolRecorderError(error)

    def start(self) -> None:
        with self._lifecycle:
            with self._receipt_guard():
                self._check_locked()
                if self._closing or self._closed:
                    raise RuntimeError("durable recorder process is closing or closed")
                if self._failed:
                    raise SpoolRecorderError(self._failed)
                if self._process is not None:
                    return
            self._start_locked(monotonic() + self._startup_timeout)

    @property
    def supports_independent_live_start(self) -> bool:
        """Only explicit embedded live-only mode can start the feed unready."""
        return self._live_only

    def start_in_background(self, *, on_failure=None) -> Thread:
        """Opt-in nonblocking startup for a separately supervised recorder.

        This does NOT grant durable readiness: callers must continue to use
        normal readiness/admission checks. No retry, socket lifecycle action,
        or silent fallback is performed here. A supervisor may report the
        failure via on_failure without blocking the feed startup thread.
        """
        if on_failure is not None and not callable(on_failure):
            raise TypeError("on_failure must be callable or None")
        with self._background_start_lock:
            worker = self._background_start_thread
            if worker is not None and worker.is_alive():
                return worker
            with self._receipt_guard():
                if self._closing or self._closed:
                    raise RuntimeError("durable recorder process is closing or closed")
                if self._failed:
                    raise SpoolRecorderError(self._failed)

            def _run():
                try:
                    self.start()
                except Exception as exc:
                    # Errors even before process creation must be visible to
                    # recovery and admission. Never leave a silent non-ready
                    # owner that can neither acknowledge nor be retried.
                    with self._receipt_guard():
                        if not self._closing and not self._closed:
                            self._fence_locked(f"background startup failed: {type(exc).__name__}: {exc}")
                    logging.getLogger(__name__).exception(
                        "Isolated durable recorder background startup failed"
                    )
                    if on_failure is not None:
                        try:
                            on_failure(exc)
                        except Exception:
                            logging.getLogger(__name__).exception(
                                "Recorder startup failure notification failed"
                            )

            try:
                worker = Thread(target=_run, name="shared-index-recorder-startup", daemon=True)
                self._background_start_thread = worker
                worker.start()
            except Exception as exc:
                self._background_start_thread = None
                with self._receipt_guard():
                    if not self._closing and not self._closed:
                        self._fence_locked(f"could not schedule recorder startup: {type(exc).__name__}: {exc}")
                raise
            return worker

    def submit_admission(self, record: MarketDataRecord) -> AdmissionTicket:
        """Submit without waiting for storage; does not authorize publication."""
        return self.submit_batch_admission((record,))

    def submit_batch_admission(self, records: tuple[MarketDataRecord, ...]) -> AdmissionTicket:
        return self._submit_batch_admission(records, synchronous=False)

    def _submit_batch_admission(self, records: tuple[MarketDataRecord, ...], *, synchronous: bool) -> AdmissionTicket:
        """Reserve an entire FIFO group atomically, with one terminal receipt.

        The existing IPC capacity and frame bounds are in records. A group is
        never split between ACKs, partially queued or partially acknowledged.
        """
        if not isinstance(records, tuple) or not 1 <= len(records) <= MAX_BATCH:
            raise ValueError("recorder submission group must contain 1..64 records")
        if any(not isinstance(record, MarketDataRecord) for record in records):
            raise TypeError("canonical market data records required")
        ticket = AdmissionTicket()
        count = len(records)
        with self._receipt_guard():
            self._check_locked(check_process=False)
            if self._closing or self._closed or self._failed or not self._ready.is_set():
                raise SpoolRecorderError(self._failed or "durable recorder is not accepting")
            if self._pending_records + self._active_records + count > self._capacity:
                self._metrics["ipc_rejected"] += count
                raise SpoolBackpressureError("bounded recorder IPC queue full")
            previous_pending = self._pending_records
            enqueued_ns = monotonic_ns()
            is_core = self._has_core_records(records)
            core_enqueued_ns = CORE_ADMISSION_ENQUEUED_NS.get()
            urgent_core = (core_enqueued_ns > 0
                           and enqueued_ns - core_enqueued_ns >= IPC_URGENT_CORE_QUEUE_AGE_NS
                           and is_core)
            delayed_option = synchronous and OPTIONS_BACKLOG.get() and not is_core
            shorten_window = (delayed_option and self._collection_pressure.active
                              and not any(item.get("delayed_option") for item in self._pending))
            microbatch = (not synchronous and MICROBATCH_DISPATCH.get()
                          and self._ack_timeout >= 2 * IPC_PRESSURED_COLLECTION_SECONDS)
            if previous_pending and not microbatch and self._pending[0].get("microbatch"):
                shorten_window = True
            self._pending.append({"records": records, "delayed_option": delayed_option,
                                  "microbatch": microbatch,
                                  "is_core": is_core,
                                  "ticket": ticket, "deadline": monotonic() + self._ack_timeout,
                                  "enqueued_ns": enqueued_ns, "synchronous": synchronous,
                                  "urgent_core": urgent_core})
            self._metrics["ipc_urgent_core_groups"] += int(urgent_core)
            self._pending_records += count
            self._metrics["ipc_admitted"] += count
            self._metrics["ipc_submission_groups"] += 1
            self._metrics["ipc_max_submission_group"] = max(self._metrics["ipc_max_submission_group"], count)
            self._metrics["ipc_queue_highwater"] = max(
                self._metrics["ipc_queue_highwater"], self._pending_records + self._active_records)
            # Wake an idle owner or a collector reaching readiness. Further
            # submissions into an already-ready backlog need no notification.
            effective_target = self._effective_ready_target_locked()
            if (_append_collector_needs_wake(previous_pending, self._pending_records,
                                             effective_target)
                    or effective_target < self._ready_group_target
                    or urgent_core or shorten_window
                    or (self._collection_pressure.active and synchronous and is_core)):
                self._condition.notify()
        return ticket

    def admit_with_sequence(self, record: MarketDataRecord) -> tuple[bool, None]:
        # Compatibility API for synchronous callers. The independent watchdog
        # guarantees termination without relying on these waiting callers.
        ticket = self._submit_batch_admission((record,), synchronous=True)
        try:
            return ticket.result(timeout=self._ack_timeout)
        except TimeoutError:
            with self._receipt_guard():
                self._check_locked(check_process=False)
                if not ticket.done():
                    self._metrics["ipc_ack_timeouts"] += 1
                    self._fence_locked("durable recorder ACK deadline exceeded")
            return ticket.result()

    def admit(self, record: MarketDataRecord) -> bool:
        return self.admit_with_sequence(record)[0]

    def _retire_locked(self, deadline: float, *, force: bool) -> None:
        process, worker, watchdog = self._process, self._io, self._watchdog
        if process is not None:
            if force and process.is_alive():
                process.kill()
            process.join(max(0, deadline - monotonic()))
            if process.is_alive():
                raise TimeoutError("old durable recorder process has not exited")
        if worker is not None and worker.ident is not None:
            worker.join(max(0, deadline - monotonic()))
            if worker.is_alive():
                raise TimeoutError("old recorder IPC owner has not retired")
        self._watchdog_stop.set()
        if watchdog is not None and watchdog.ident is not None:
            watchdog.join(max(0, deadline - monotonic()))
            if watchdog.is_alive():
                raise TimeoutError("old recorder deadline watchdog has not retired")
        with self._condition:
            if not self._condition.wait_for(lambda: self._fault_dispatches_inflight == 0 and not self._fault_wakeups,
                                            timeout=max(0, deadline - monotonic())):
                raise TimeoutError("old recorder fault notifications have not retired")
            self._process = self._io = self._pipe = self._watchdog = None
            self._ready.clear()
            self._manifest = None
        if process is not None:
            process.close()

    def retry_spool_recorder(self) -> bool:
        with self._lifecycle:
            with self._receipt_guard():
                self._check_locked()
                if self._closing or self._closed or not self._failed:
                    return False
            deadline = monotonic() + self._startup_timeout
            started = monotonic_ns()
            with self._condition:
                self._metrics["ipc_recovery_attempts"] += 1
            success = False
            try:
                self._retire_locked(deadline, force=True)
                self._start_locked(deadline)
                success = True
                return True
            finally:
                with self._condition:
                    self._metrics["ipc_recovery_successes" if success else "ipc_recovery_failures"] += 1
                    elapsed = max(0, monotonic_ns() - started)
                    self._metrics["ipc_recovery_total_ns"] += elapsed
                    self._metrics["ipc_recovery_max_ns"] = max(self._metrics["ipc_recovery_max_ns"], elapsed)

    def _recorder_snapshot_locked(self) -> dict:
        self._check_locked()
        process = self._process
        now = monotonic()
        now_ns = monotonic_ns()
        oldest = self._oldest_outstanding_locked()
        return {
            **self._snapshot.get("recorder", {}), **self._metrics,
            "live_only": self._live_only,
            "enabled": not self._closed,
            "running": bool(process and process.is_alive() and self._ready.is_set() and not self._failed),
            "failed": self._failed is not None,
            "error": self._failed,
            "process_isolated": True,
            "process_pid": process.pid if process else None,
            "process_generation": self._generation,
            "ipc_pending": self._pending_records, "ipc_in_flight": self._active_records,
            "ipc_capacity": self._capacity,
            "ipc_append_pressure_active": self._collection_pressure.active,
            "ipc_append_collection_window_ms": self._collection_pressure.window * 1000,
            "ipc_effective_collection_window_ms": self._effective_collection_window_locked() * 1000,
            "ipc_available_capacity": self._capacity - self._pending_records - self._active_records,
            "ipc_oldest_outstanding_age_ms": (round(max(0, now_ns - oldest["enqueued_ns"]) / 1e6, 3)
                                               if oldest is not None else None),
            "ipc_oldest_ack_budget_remaining_ms": (round(max(0., oldest["deadline"] - now) * 1000, 3)
                                                    if oldest is not None else None),
            # A durable ACK may precede its status sample. Keep separate clocks.
            "status_age_seconds": max(0., now - self._last_status_reply) if self._last_status_reply is not None else None,
            "ipc_last_reply_age_seconds": max(0., now - self._last_reply) if self._last_reply else None,
            "ipc_worker_alive": bool(self._io and self._io.is_alive()),
            "ipc_deadline_watchdog_alive": bool(self._watchdog and self._watchdog.is_alive()),
            "ipc_phase": self._ipc_phase,
            "startup_stage": self._startup_stage,
            "startup_stages_ms": dict(self._startup_stages_ms),
            "startup_elapsed_ms": self._startup_elapsed_ms_locked(),
            "last_fence_evidence": self._last_fence_evidence,
            "ipc_fault_notifications_in_flight": self._fault_dispatches_inflight,
            "ipc_rtt_max_ms": round((self._metrics.get("ipc_send_max_ns", 0) + self._metrics.get("ipc_receive_max_ns", 0)) / 1_000_000.0, 3),
        }

    def _capture_recorder_latency_locked(self):
        return tuple(self._ipc_rtt_samples_ns), tuple(self._ipc_queue_wait_samples_ns)

    def _add_recorder_latency(self, sample, latency):
        rtt, queue = latency
        sample.update({
            "ipc_rtt_p50_ms": self._percentile_ms(rtt, 50.0),
            "ipc_rtt_p95_ms": self._percentile_ms(rtt, 95.0),
            "ipc_rtt_p99_ms": self._percentile_ms(rtt, 99.0),
            "ipc_queue_wait_p99_ms": self._percentile_ms(queue, 99.0),
        })

    def recorder_snapshot(self) -> dict:
        with self._receipt_guard():
            sample = self._recorder_snapshot_locked()
            latency = self._capture_recorder_latency_locked()
        self._add_recorder_latency(sample, latency)
        return deepcopy(sample)

    def snapshot(self) -> dict:
        with self._receipt_guard():
            sample = {**self._snapshot, "recorder": self._recorder_snapshot_locked()}
            latency = self._capture_recorder_latency_locked()
        self._add_recorder_latency(sample["recorder"], latency)
        return deepcopy(sample)

    def try_external_replay_manifest(self) -> dict | None:
        with self._receipt_guard():
            self._check_locked()
            if self._failed or self._closing or self._closed:
                return None
            manifest, generation = self._manifest, self._generation
        sample = deepcopy(manifest)
        # Copying must not resurrect a retired/fenced owner's manifest.
        with self._receipt_guard():
            self._check_locked()
            if self._failed or self._closing or self._closed or self._generation != generation:
                return None
        return sample

    def close(self, timeout: float = 10.) -> None:
        if type(timeout) not in (float, int) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("close timeout must be finite and positive")
        deadline = monotonic() + timeout
        if not self._lifecycle.acquire(timeout=timeout):
            raise TimeoutError("recorder lifecycle lock deadline exceeded")
        try:
            with self._receipt_guard():
                if self._closed:
                    return
                self._closing = True
                remaining = max(0, deadline - monotonic())
                self._close_deadline = deadline - min(.5, remaining / 5)
                self._check_locked()
                failed = bool(self._failed)
                self._condition.notify_all()
            worker = self._io
            if worker is not None and not failed:
                worker.join(max(0, self._close_deadline - monotonic()))
                with self._receipt_guard():
                    if worker.is_alive():
                        self._fence_locked("recorder close deadline exceeded")
                    failed = bool(self._failed)
            # A close receipt is not enough if the child hangs or exits
            # abnormally after sending it. Use the same reserved cleanup
            # budget, fence, and forcibly reap rather than leaking ownership.
            process = self._process
            if process is not None and not failed:
                process.join(max(0, self._close_deadline - monotonic()))
                with self._receipt_guard():
                    if process.is_alive():
                        self._fence_locked("recorder child did not exit after close ACK")
                    elif process.exitcode != 0:
                        self._fence_locked(f"recorder child exit code {process.exitcode} after close ACK")
                    failed = bool(self._failed)
            self._retire_locked(deadline, force=failed)
            with self._condition:
                self._closed = True
            if failed:
                raise SpoolRecorderError(self._failed or "recorder did not close cleanly")
        finally:
            self._lifecycle.release()


