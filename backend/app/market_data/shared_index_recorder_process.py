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
import multiprocessing as mp
import os
import pickle
from threading import Condition, Event, Lock, Thread
from time import monotonic, monotonic_ns, sleep, thread_time_ns
from typing import Any

from .contracts import InstrumentType, MarketDataRecord
from .shared_index_admission_continuation import (
    AdmissionTicket, CORE_ADMISSION_ENQUEUED_NS, OPTIONS_BACKLOG, notify_admission_wakeups,
)
from .shared_index_spool_recorder import (
    SharedIndexSpoolRecorder, SpoolBackpressureError, SpoolRecorderError, _append_collector_needs_wake, _synchronous_lane_group_ready,
)

MAX_BATCH = 64
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
STATUS_INTERVAL = .2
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
    from .shared_index_observation_journal import SharedIndexObservationJournal

    journal = None
    try:
        _bind_parent_lifetime(parent_pid)
        journal = SharedIndexObservationJournal(path, **options)
        if checkpoint_delay_ms:
            # Synthetic benchmark injection only; not a production setting.
            recorder = journal._spool_recorder
            save = recorder._save_checkpoint
            def delayed_checkpoint(offset):
                sleep(checkpoint_delay_ms / 1000)
                return save(offset)
            recorder._save_checkpoint = delayed_checkpoint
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
            return snapshot, manifest

        _send(pipe, ("ready", status()))

        incoming: deque[tuple[str, Any]] = deque()
        in_cond = Condition()
        reader_done = False
        reader_error: list[BaseException] = []

        def _read_pipe() -> None:
            nonlocal reader_done
            try:
                while True:
                    msg = _receive(pipe)
                    with in_cond:
                        incoming.append(msg)
                        in_cond.notify()
            except (EOFError, BrokenPipeError, OSError):
                with in_cond:
                    reader_done = True
                    in_cond.notify()
            except BaseException as exc:
                with in_cond:
                    reader_error.append(exc)
                    reader_done = True
                    in_cond.notify()

        Thread(target=_read_pipe, name="recorder-child-pipe-reader", daemon=True).start()

        last_status = monotonic()
        while True:
            with in_cond:
                while not incoming and not reader_done:
                    in_cond.wait()
                if reader_error:
                    raise reader_error[0]
                if not incoming and reader_done:
                    return
                command, data = incoming.popleft()
                append_batches = None
                if command == "append":
                    append_batches = [data]
                    total_records = len(data) if isinstance(data, tuple) else 0
                    segmented = bool(options.get("spool_segmented", False))
                    max_target = 64 if segmented else 256
                    max_combined = 64 if segmented else 512
                    coalesce_deadline = monotonic() + (0.0 if segmented else 0.020)
                    while total_records < max_target and not reader_done:
                        while incoming and incoming[0][0] == "append":
                            next_data = incoming[0][1]
                            next_len = len(next_data) if isinstance(next_data, tuple) else 0
                            if total_records + next_len > max_combined:
                                break
                            incoming.popleft()
                            append_batches.append(next_data)
                            total_records += next_len
                        if total_records >= max_target or (incoming and incoming[0][0] != "append"):
                            break
                        remaining = coalesce_deadline - monotonic()
                        if remaining <= 0:
                            break
                        in_cond.wait(remaining)

            if command == "close":
                journal.close()
                journal = None
                _send(pipe, ("closed", None))
                return
            if command == "status":
                _send(pipe, ("status", status()))
                last_status = monotonic()
                continue
            if command != "append" or not append_batches:
                raise ValueError("invalid recorder IPC command")
            for batch_data in append_batches:
                if not isinstance(batch_data, tuple) or not 1 <= len(batch_data) <= MAX_BATCH:
                    raise ValueError("invalid recorder IPC command")
                if any(not isinstance(record, MarketDataRecord) for record in batch_data):
                    raise TypeError("invalid recorder IPC record")
            if len(append_batches) == 1:
                journal.admit_spool_batch(append_batches[0])
            else:
                combined = tuple(rec for batch_data in append_batches for rec in batch_data)
                journal.admit_spool_coalesced_batch(combined)
            now = monotonic()
            send_status = now - last_status >= STATUS_INTERVAL
            for idx, batch_data in enumerate(append_batches):
                is_last = idx == len(append_batches) - 1
                if is_last and send_status:
                    _send(pipe, ("ack_status_pending", (len(batch_data), None)))
                    _send(pipe, ("status", status()))
                    last_status = monotonic()
                else:
                    _send(pipe, ("ack", (len(batch_data), None)))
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
                 checkpoint_delay_ms: float = 0., live_only: bool = False,
                 pipeline_appends: bool = False, _child_target=_recorder_child,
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
        self._condition = Condition()
        self._pipeline_appends = bool(pipeline_appends)
        self._pending = deque()
        self._active = []
        self._active_batches = deque()
        self._pending_records = self._active_records = 0
        self._process = None
        self._io = None
        self._reader = None
        self._status_inflight = False
        self._close_acked = False
        self._watchdog = None
        self._watchdog_stop = Event()
        self._pipe = None
        self._ready = Event()
        self._closing = False
        self._closed = False
        self._failed = None
        self._snapshot = {}
        self._manifest = None
        self._last_reply = 0.
        self._last_status_reply = None
        self._ipc_phase = "NOT_STARTED"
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
            now_ns = monotonic_ns()
            def age_ms(requests):
                return (round(max(0, now_ns - requests[0]["enqueued_ns"]) / 1e6, 3)
                        if requests else None)
            # Capture bounded metadata before fencing clears the queues. No
            # disk read, broker payload, traceback or unbounded history.
            self._last_fence_evidence = {
                "reason": self._failed, "generation": self._generation,
                "ipc_phase": self._ipc_phase,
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
            self._pending_records = self._active_records = 0
        self._ready.set()
        self._watchdog_stop.set()
        self._condition.notify_all()

    def _check_locked(self, *, check_process: bool = True) -> None:
        if self._failed is None and self._process is not None:
            if check_process and not self._closing and self._process.pid is not None and not self._process.is_alive():
                self._fence_locked("durable recorder process exited")
                return
            oldest = self._active[0] if self._active else (self._pending[0] if self._pending else None)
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
                oldest = self._active[0] if self._active else (self._pending[0] if self._pending else None)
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
        # An already delayed core claim must not pay another optional
        # collection wait. Flush the existing FIFO prefix, including any
        # earlier options, without changing its durable receipt deadline.
        if any(item.get("urgent_core", False) for item in self._pending):
            # Synchronous lane workers release their next claims only after
            # this exchange. Under slow exchanges, immediate tiny core-only
            # fsyncs can trap options behind a repeating series of small
            # batches. Keep the original unpressured 2ms absolute group cap
            # for synchronous cohorts; no fresh wait on an already aged group.
            if self._collection_pressure.active and all(
                    item.get("synchronous") for item in self._pending):
                return IPC_APPEND_COLLECTION_SECONDS
            return 0.
        # A nonblocking continuation still holds a per-key claim until ACK.
        # At 100 ticks/s per futures key, an 8ms wait plus IPC/fsync overhead
        # can exceed the interarrival period even on healthy storage. Never
        # apply the longer options-only collection window to a core receipt.
        if self._collection_pressure.active and any(
                item.get("delayed_option") or self._has_core_records(item["records"]) for item in self._pending):
            return IPC_APPEND_COLLECTION_SECONDS
        return self._collection_pressure.window

    def _effective_ready_target_locked(self):
        count = self._pending_records
        base = self._ready_group_target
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

    def _claim_ipc_batch_locked(self):
        """Claim a FIFO prefix of whole submission groups under the ACK lock.

        Build the outgoing frame in the same pass as the dequeue. Keep queue
        age measured at claim start, and do not allocate a second per-group
        timing list or walk the claimed groups again to flatten records.
        """
        claimed_ns = monotonic_ns()
        batch = []
        records = []
        count = weighted_wait = max_wait = 0
        while self._pending:
            item = self._pending[0]
            size = len(item["records"])
            if count + size > MAX_BATCH:
                break
            batch.append(self._pending.popleft())
            records.extend(item["records"])
            count += size
            wait = max(0, claimed_ns - item["enqueued_ns"])
            weighted_wait += wait * size
            max_wait = max(max_wait, wait)
        if not batch:
            raise RuntimeError("recorder cannot claim pending submission group")
        self._metrics["ipc_group_capacity_unused_records"] += MAX_BATCH - count
        if self._pending and count < MAX_BATCH:
            # A whole following group did not fit; do not fragment it to
            # make utilization look better.
            self._metrics["ipc_group_boundary_limited_batches"] += 1
        self._active = batch
        self._pending_records -= count
        self._active_records = count
        self._observe_ipc_locked("queue_wait", weighted_wait,
                                 count=count, maximum_ns=max_wait)
        self._ipc_queue_wait_samples_ns.append(max_wait)
        return batch, tuple(records)

    def _run_ipc_reader(self) -> None:
        try:
            while True:
                recv_started, recv_cpu = monotonic_ns(), thread_time_ns()
                kind, result = _receive(self._pipe)
                recv_done, recv_cpu_done = monotonic_ns(), thread_time_ns()
                wakeups = []
                with self._receipt_guard():
                    self._check_locked(check_process=False)
                    if self._failed:
                        return
                    if kind == "error":
                        raise SpoolRecorderError(str(result))
                    self._last_reply = monotonic()
                    if kind in ("ack", "ack_status_pending"):
                        if not self._active_batches:
                            raise RuntimeError("unexpected durable recorder ACK")
                        batch, count, sent_ns, send_ns, send_cpu = self._active_batches.popleft()
                        receive_ns = max(0, recv_done - sent_ns)
                        receive_cpu = max(0, recv_cpu_done - recv_cpu)
                        self._observe_ipc_locked("send", send_ns, cpu_ns=send_cpu)
                        self._observe_ipc_locked("receive", receive_ns, cpu_ns=receive_cpu)
                        status_pending = kind == "ack_status_pending"
                        if (not isinstance(result, tuple) or len(result) != 2
                                or type(result[0]) is not int or result[0] != count
                                or (status_pending and result[1] is not None)):
                            raise RuntimeError("incomplete durable recorder ACK")
                        self._collection_pressure.observe(send_ns + receive_ns)
                        self._ipc_rtt_samples_ns.append(send_ns + receive_ns)
                        self._metrics["ipc_acked"] += count
                        self._metrics["ipc_batches"] += 1
                        self._metrics["ipc_max_batch"] = max(self._metrics["ipc_max_batch"], count)
                        batch_ids = {id(req) for req in batch}
                        self._active = [req for req in self._active if id(req) not in batch_ids]
                        self._active_records = max(0, self._active_records - count)
                        resolve_started, resolve_cpu = monotonic_ns(), thread_time_ns()
                        for request in batch:
                            wakeup = request["ticket"]._settle()
                            if wakeup is not None:
                                wakeups.append(wakeup)
                        self._observe_ipc_locked("receipt_resolution", monotonic_ns() - resolve_started,
                                                 cpu_ns=thread_time_ns() - resolve_cpu)
                        if result[1] is not None:
                            self._apply_status_locked(result[1])
                        if not self._active_batches and not self._failed:
                            self._ipc_phase = "POST_ACK_STATUS" if status_pending else "IDLE"
                        self._condition.notify_all()
                    elif kind == "status":
                        self._status_inflight = False
                        self._apply_status_locked(result)
                        if not self._active_batches and not self._failed:
                            self._ipc_phase = "IDLE"
                        self._condition.notify_all()
                    elif kind == "closed":
                        self._manifest = None
                        self._close_acked = True
                        self._condition.notify_all()
                        return
                    else:
                        raise RuntimeError(f"invalid recorder IPC response: {kind}")
                if wakeups:
                    notify_started, notify_cpu = monotonic_ns(), thread_time_ns()
                    notify_admission_wakeups(wakeups)
                    with self._condition:
                        self._observe_ipc_locked("receipt_notification", monotonic_ns() - notify_started,
                                                 cpu_ns=thread_time_ns() - notify_cpu)
        except BaseException as exc:
            with self._receipt_guard():
                self._fence_locked(f"{type(exc).__name__}: {exc}")
                self._condition.notify_all()

    def _run_ipc_pipelined(self) -> None:
        reader = None
        try:
            kind, sample = _receive(self._pipe)
            if kind != "ready":
                raise SpoolRecorderError(str(sample))
            with self._receipt_guard():
                self._last_reply = monotonic()
                self._apply_status_locked(sample)
                self._status_inflight = False
                self._close_acked = False
                self._active_batches.clear()
                self._ready.set()
            reader = Thread(target=self._run_ipc_reader, name="shared-index-recorder-ipc-reader", daemon=True)
            self._reader = reader
            reader.start()
            while True:
                with self._receipt_guard():
                    if not self._pending and not self._closing and not self._failed:
                        self._condition.wait_for(
                            lambda: bool(self._pending) or self._closing or self._failed is not None,
                            timeout=min(STATUS_INTERVAL, self._ack_timeout / 4),
                        )
                    if self._failed:
                        return
                    if self._pending:
                        oldest = self._pending[0]
                        window = 0.0
                        deadline = _ipc_dispatch_deadline(oldest, window)
                        if self._pending_records < self._effective_ready_target_locked() and not self._closing and not self._failed:
                            remaining = deadline - monotonic()
                            if remaining > 0:
                                collect_started, collect_cpu = monotonic_ns(), thread_time_ns()
                                while remaining > 0 and self._pending_records < self._effective_ready_target_locked() and not self._closing and not self._failed:
                                    self._condition.wait(remaining)
                                    window = min(window, self._effective_collection_window_locked())
                                    deadline = min(deadline, _ipc_dispatch_deadline(oldest, window))
                                    remaining = deadline - monotonic()
                                self._observe_ipc_locked("collection_wait", monotonic_ns() - collect_started,
                                                         cpu_ns=thread_time_ns() - collect_cpu)
                        self._check_locked(check_process=False)
                        if self._failed:
                            return
                        exit_reason = _ipc_collection_exit(
                            self._pending_records, self._effective_ready_target_locked(),
                            self._closing, monotonic(), oldest, window)
                        if exit_reason is None:
                            raise RuntimeError("recorder collector exited before readiness")
                        self._metrics[f"ipc_collection_exit_{exit_reason}"] += 1
                        if any(item.get("urgent_core", False) for item in self._pending):
                            self._metrics["ipc_urgent_core_flush_batches"] += 1
                        prior_active = self._active
                        prior_active_records = self._active_records
                        batch, data = self._claim_ipc_batch_locked()
                        self._active = prior_active + batch
                        self._active_records = prior_active_records + len(data)
                        if self._collection_pressure.active:
                            self._metrics["ipc_pressured_collection_batches"] += 1
                            self._metrics["ipc_pressured_collection_records"] += len(data)
                        command = "append"
                        self._ipc_phase = "APPEND_EXCHANGE"
                    elif self._closing:
                        if self._active_batches or self._status_inflight:
                            self._condition.wait_for(
                                lambda: (not self._active_batches and not self._status_inflight) or self._failed is not None,
                                timeout=self._ack_timeout,
                            )
                            if self._failed:
                                return
                        command = "close"
                        data = None
                        self._ipc_phase = "CLOSE_EXCHANGE"
                    else:
                        if self._active_batches or self._status_inflight:
                            continue
                        command = "status"
                        data = None
                        self._status_inflight = True
                        self._ipc_phase = "STATUS_EXCHANGE"

                send_started, send_cpu_started = monotonic_ns(), thread_time_ns()
                if command == "append":
                    with self._condition:
                        entry = [batch, len(data), 0, 0, 0]
                        self._active_batches.append(entry)
                    _send(self._pipe, ("append", data))
                    send_done, send_cpu_done = monotonic_ns(), thread_time_ns()
                    entry[2] = send_done
                    entry[3] = max(0, send_done - send_started)
                    entry[4] = max(0, send_cpu_done - send_cpu_started)
                elif command == "status":
                    _send(self._pipe, ("status", None))
                    with self._condition:
                        self._condition.wait_for(
                            lambda: not self._status_inflight or self._failed is not None,
                            timeout=self._ack_timeout,
                        )
                        if self._failed:
                            return
                else:
                    _send(self._pipe, ("close", None))
                    with self._condition:
                        self._condition.wait_for(
                            lambda: self._close_acked or self._failed is not None,
                            timeout=self._ack_timeout,
                        )
                    return
        except BaseException as exc:
            with self._receipt_guard():
                self._fence_locked(f"{type(exc).__name__}: {exc}")
                self._condition.notify_all()
        finally:
            if reader is not None and reader.is_alive():
                reader.join(timeout=2.0)
            if self._pipe is not None:
                self._pipe.close()

    def _run_ipc(self) -> None:
        if self._pipeline_appends:
            return self._run_ipc_pipelined()
        try:
            kind, sample = _receive(self._pipe)
            if kind != "ready":
                raise SpoolRecorderError(str(sample))
            with self._receipt_guard():
                self._last_reply = monotonic()
                self._apply_status_locked(sample)
                self._ready.set()
            while True:
                with self._receipt_guard():
                    if not self._pending and not self._closing and not self._failed:
                        # Ignore spurious notifications without extending the
                        # original bounded heartbeat deadline.
                        self._condition.wait_for(
                            lambda: bool(self._pending) or self._closing or self._failed is not None,
                            timeout=min(STATUS_INTERVAL, self._ack_timeout / 4),
                        )
                    if self._failed:
                        return
                    if self._pending:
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
                        command = "append"
                    else:
                        command = "close" if self._closing else "status"
                        data = None
                    self._ipc_phase = command.upper() + "_EXCHANGE"
                kind, result, send_ns, receive_ns, send_cpu, receive_cpu = self._exchange(command, data)
                wakeups = []
                status_pending = command == "append" and kind == "ack_status_pending"
                try:
                    with self._receipt_guard():
                        if command == "append":
                            self._observe_ipc_locked("send", send_ns, cpu_ns=send_cpu)
                            self._observe_ipc_locked("receive", receive_ns, cpu_ns=receive_cpu)
                        self._check_locked(check_process=False)
                        if self._failed:
                            # Timeout already fenced all callers: a late fsync
                            # remains on disk, never turns into a live ACK.
                            return
                        self._last_reply = monotonic()
                        self._ipc_phase = "RESOLVING_" + command.upper()
                        if command == "append":
                            if (kind not in ("ack", "ack_status_pending") or not isinstance(result, tuple)
                                    or len(result) != 2 or type(result[0]) is not int or result[0] != len(data)
                                    or (status_pending and result[1] is not None)):
                                raise RuntimeError("incomplete durable recorder ACK")
                            # Wall exchange time includes durable fsync and
                            # scheduling/IPC contention, not causal disk attribution.
                            # Do not modify any outstanding receipt deadline.
                            self._collection_pressure.observe(send_ns + receive_ns)
                            self._ipc_rtt_samples_ns.append(send_ns + receive_ns)
                            self._metrics["ipc_acked"] += len(data)
                            self._metrics["ipc_batches"] += 1
                            self._metrics["ipc_max_batch"] = max(self._metrics["ipc_max_batch"], len(data))
                            self._active = []
                            self._active_records = 0
                            resolve_started, resolve_cpu = monotonic_ns(), thread_time_ns()
                            for request in batch:
                                wakeup = request["ticket"]._settle()
                                if wakeup is not None:
                                    wakeups.append(wakeup)
                            self._observe_ipc_locked("receipt_resolution", monotonic_ns() - resolve_started,
                                                     cpu_ns=thread_time_ns() - resolve_cpu)
                            if result[1] is not None:
                                self._apply_status_locked(result[1])
                        elif command == "status":
                            self._observe_ipc_locked("idle_status_exchange", send_ns + receive_ns,
                                                     cpu_ns=send_cpu + receive_cpu)
                            if kind != "status":
                                raise RuntimeError("invalid recorder status response")
                            self._apply_status_locked(result)
                        else:
                            if kind != "closed":
                                raise RuntimeError("recorder close was not acknowledged")
                            self._manifest = None
                            return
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
                self._fence_locked("durable recorder startup deadline exceeded")
        with self._condition:
            error = self._failed
        if error:
            self._retire_locked(deadline, force=True)
            raise SpoolRecorderError(error)

    def start(self) -> None:
        with self._lifecycle:
            with self._receipt_guard():
                self._check_locked()
                if self._process is not None:
                    if self._failed:
                        raise SpoolRecorderError(self._failed)
                    return
            self._start_locked(monotonic() + self._startup_timeout)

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
            core_enqueued_ns = CORE_ADMISSION_ENQUEUED_NS.get()
            urgent_core = (core_enqueued_ns > 0
                           and enqueued_ns - core_enqueued_ns >= IPC_URGENT_CORE_QUEUE_AGE_NS
                           and self._has_core_records(records))
            delayed_option = synchronous and OPTIONS_BACKLOG.get() and not self._has_core_records(records)
            shorten_window = (delayed_option and self._collection_pressure.active
                              and not any(item.get("delayed_option") for item in self._pending))
            self._pending.append({"records": records, "delayed_option": delayed_option,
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
                    or (self._collection_pressure.active and self._has_core_records(records))):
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
        process, worker, reader, watchdog = self._process, self._io, self._reader, self._watchdog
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
        if reader is not None and reader.ident is not None:
            reader.join(max(0, deadline - monotonic()))
            if reader.is_alive():
                raise TimeoutError("old recorder IPC reader has not retired")
        self._watchdog_stop.set()
        if watchdog is not None and watchdog.ident is not None:
            watchdog.join(max(0, deadline - monotonic()))
            if watchdog.is_alive():
                raise TimeoutError("old recorder deadline watchdog has not retired")
        with self._condition:
            if not self._condition.wait_for(lambda: self._fault_dispatches_inflight == 0 and not self._fault_wakeups,
                                            timeout=max(0, deadline - monotonic())):
                raise TimeoutError("old recorder fault notifications have not retired")
            self._process = self._io = self._reader = self._pipe = self._watchdog = None
            self._active_batches.clear()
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
        oldest = self._active[0] if self._active else (self._pending[0] if self._pending else None)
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
            "last_fence_evidence": self._last_fence_evidence,
            "ipc_fault_notifications_in_flight": self._fault_dispatches_inflight,
            "ipc_rtt_p50_ms": self._percentile_ms(self._ipc_rtt_samples_ns, 50.0),
            "ipc_rtt_p95_ms": self._percentile_ms(self._ipc_rtt_samples_ns, 95.0),
            "ipc_rtt_p99_ms": self._percentile_ms(self._ipc_rtt_samples_ns, 99.0),
            "ipc_rtt_max_ms": round((self._metrics.get("ipc_send_max_ns", 0) + self._metrics.get("ipc_receive_max_ns", 0)) / 1_000_000.0, 3),
            "ipc_queue_wait_p99_ms": self._percentile_ms(self._ipc_queue_wait_samples_ns, 99.0),
        }

    def recorder_snapshot(self) -> dict:
        # Child samples are replaced wholesale, never mutated by the parent.
        # Capture consistent scalar metrics and sample references under the
        # ACK lock, then copy nested fields without delaying receipt resolution.
        with self._receipt_guard():
            sample = self._recorder_snapshot_locked()
        return deepcopy(sample)

    def snapshot(self) -> dict:
        with self._receipt_guard():
            sample = {**self._snapshot, "recorder": self._recorder_snapshot_locked()}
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
                self._check_locked()
                failed = bool(self._failed)
                self._condition.notify_all()
            worker = self._io
            if worker is not None and not failed:
                remaining = max(0, deadline - monotonic())
                worker.join(max(0, remaining - min(.5, remaining / 5)))
                with self._receipt_guard():
                    if worker.is_alive():
                        self._fence_locked("recorder close deadline exceeded")
                    failed = bool(self._failed)
            self._retire_locked(deadline, force=failed)
            with self._condition:
                self._closed = True
            if failed:
                raise SpoolRecorderError(self._failed or "recorder did not close cleanly")
        finally:
            self._lifecycle.release()
