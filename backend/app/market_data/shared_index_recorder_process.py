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

from .contracts import MarketDataRecord
from .shared_index_admission_continuation import AdmissionTicket, notify_admission_wakeups
from .shared_index_spool_recorder import SpoolRecorderError

MAX_BATCH = 64
MAX_MESSAGE_BYTES = 8 * 1024 * 1024
STATUS_INTERVAL = .2
# Pressure-aware group collection trades at most one additional millisecond
# of deliberate collection for fewer storage barriers. The healthy path is
# unchanged and no group is delayed past its oldest receipt deadline.
COLLECT_FAST_NS = 1_000_000
COLLECT_PRESSURED_NS = 2_000_000
COLLECT_FAST_TARGET = 4
COLLECT_PRESSURED_TARGET = 8
COLLECT_ENTER_PRESSURE_NS = 1_000_000
COLLECT_EXIT_PRESSURE_NS = 500_000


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
            snapshot, manifest = journal.snapshot(), journal.try_external_replay_manifest()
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
        last_status = monotonic()
        while True:
            command, data = _receive(pipe)
            if command == "close":
                journal.close()
                journal = None
                _send(pipe, ("closed", None))
                return
            if command == "status":
                _send(pipe, ("status", status()))
                last_status = monotonic()
                continue
            if command != "append" or not isinstance(data, tuple) or not 1 <= len(data) <= MAX_BATCH:
                raise ValueError("invalid recorder IPC command")
            if any(not isinstance(record, MarketDataRecord) for record in data):
                raise TypeError("invalid recorder IPC record")
            # The entire group is validated before submission. A response is
            # sent only after the original spool fsync fence acknowledges it.
            journal.admit_spool_batch(data)
            sample = None
            if monotonic() - last_status >= STATUS_INTERVAL:
                sample = status()
                last_status = monotonic()
            _send(pipe, ("ack", (len(data), sample)))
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

    This is the data-only feed-owner journal interface. It deliberately has
    no synchronous SQLite replay/write or scanner/checkpoint APIs in the
    parent; independent consumers use the committed-prefix external reader.
    """

    def __init__(self, path: str, *, spool_path: str, ipc_capacity: int = 4096,
                 ack_timeout_seconds: float = 10., startup_timeout_seconds: float = 30.,
                 checkpoint_delay_ms: float = 0., _child_target=_recorder_child,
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
        if journal_options.get("external_replay_enabled", True) is not True:
            raise ValueError("isolated recorder requires external replay")
        self._path = str(path)
        self._options = {
            **journal_options, "spool_path": str(spool_path),
            "spool_append_batch_wait_seconds": 0.,
            # A single serial IPC child already owns the group; do not pay
            # another supervisor queue and per-record Event handoff.
            "_spool_exclusive_append": True,
            "external_replay_enabled": True,
        }
        self._capacity = ipc_capacity
        self._ack_timeout = float(ack_timeout_seconds)
        self._startup_timeout = float(startup_timeout_seconds)
        self._checkpoint_delay_ms = float(checkpoint_delay_ms)
        self._child_target = _child_target
        self._lifecycle = Lock()
        self._condition = Condition()
        self._pending = deque()
        self._active = []
        self._pending_records = self._active_records = 0
        self._append_receive_ewma_ns = 0
        self._collection_pressured = False
        self._collection_target = COLLECT_FAST_TARGET
        self._process = None
        self._io = None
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
        self._last_status_reply = 0.
        self._fault_wakeups = []
        self._fault_dispatches_inflight = 0
        self._generation = 0
        self._metrics = {
            "ipc_admitted": 0, "ipc_acked": 0, "ipc_rejected": 0,
            "ipc_cancelled_before_send": 0, "ipc_uncertain": 0,
            "ipc_pressure_collection_batches": 0,
            "ipc_pressure_collection_records": 0,
            "ipc_batches": 0, "ipc_max_batch": 0, "ipc_queue_highwater": 0,
            "ipc_ack_timeouts": 0,
            "ipc_submission_groups": 0, "ipc_max_submission_group": 0,
            "ipc_fault_wakeup_batches": 0, "ipc_fault_wakeup_callbacks": 0,
            "ipc_fault_wakeup_errors": 0, "ipc_watchdog_wakes": 0,
            "ipc_watchdog_max_lateness_ns": 0, "ipc_recovery_attempts": 0,
            "ipc_recovery_successes": 0, "ipc_recovery_failures": 0,
            "ipc_recovery_total_ns": 0, "ipc_recovery_max_ns": 0,
        }
        for phase in ("queue_wait", "send", "receive", "receipt_resolution", "receipt_notification"):
            for measure in ("count", "total_ns", "max_ns"):
                self._metrics[f"ipc_{phase}_{measure}"] = 0
            if phase != "queue_wait":
                for measure in ("cpu_total_ns", "cpu_max_ns"):
                    self._metrics[f"ipc_{phase}_{measure}"] = 0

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
            self._manifest = None
            self._metrics["ipc_cancelled_before_send"] += self._pending_records
            self._metrics["ipc_uncertain"] += self._active_records
            # Active requests precede pending requests in admission FIFO.
            # All receipts become terminal before any scheduler can run.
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
            elif oldest is None and not self._closing and self._last_reply and now - self._last_reply > self._ack_timeout:
                self._fence_locked("durable recorder response deadline exceeded")

    def _watch_deadlines(self) -> None:
        # Receipts expire without a waiting caller or a health poll. Use a
        # separate interruptible timer so every admission does not wake an
        # additional thread competing for the event/IPC CPU budget. ACK and
        # submit also check the exact deadline under the receipt-owner lock.
        interval = min(.025, self._ack_timeout / 8)
        while True:
            due_ns = monotonic_ns() + int(interval * 1e9)
            if self._watchdog_stop.wait(interval):
                return
            with self._receipt_guard():
                self._metrics["ipc_watchdog_wakes"] += 1
                self._metrics["ipc_watchdog_max_lateness_ns"] = max(
                    self._metrics["ipc_watchdog_max_lateness_ns"], max(0, monotonic_ns() - due_ns))
                if self._failed or (self._closing and not self._pending and not self._active):
                    return
                self._check_locked(check_process=False)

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

    def _run_ipc(self) -> None:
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
                        self._condition.wait(min(STATUS_INTERVAL, self._ack_timeout / 4))
                    if self._failed:
                        return
                    if self._pending:
                        # Only adapt after confirmed ACK latency; an isolated
                        # spike decays and hysteresis avoids oscillating modes.
                        # Time is anchored to enqueue, never restarted after
                        # an earlier slow exchange or a spurious wakeup.
                        pressured = self._collection_pressured
                        window_ns = COLLECT_PRESSURED_NS if pressured else COLLECT_FAST_NS
                        self._collection_target = COLLECT_PRESSURED_TARGET if pressured else COLLECT_FAST_TARGET
                        first = self._pending[0]
                        deadline = min(first["deadline"], (first["enqueued_ns"] + window_ns) / 1e9)
                        while self._pending_records < self._collection_target and not self._closing and not self._failed:
                            remaining = deadline - monotonic()
                            if remaining <= 0:
                                break
                            self._condition.wait(remaining)
                        if self._failed:
                            return
                        # Never split a submitted group across IPC/fsync ACKs.
                        # A group counts by records, not request objects.
                        self._active = []
                        count = 0
                        while self._pending:
                            size = len(self._pending[0]["records"])
                            if count + size > MAX_BATCH:
                                break
                            self._active.append(self._pending.popleft())
                            count += size
                        self._pending_records -= count
                        self._active_records = count
                        batch = self._active
                        claimed_ns = monotonic_ns()
                        # FIFO receipt ordering makes the first wait maximal.
                        # No intermediate list or second pass under the ACK lock.
                        total_wait_ns = sum((claimed_ns - item["enqueued_ns"]) * len(item["records"])
                                            for item in batch)
                        self._observe_ipc_locked("queue_wait", total_wait_ns, count=count,
                                                 maximum_ns=claimed_ns - batch[0]["enqueued_ns"])
                        command = "append"
                        data = None
                    else:
                        command = "close" if self._closing else "status"
                        data = None
                if command == "append":
                    # The owner has exclusively claimed these immutable tuples.
                    # Flatten outside the admission/ACK lock; one group needs
                    # no second allocation at all.
                    data = batch[0]["records"] if len(batch) == 1 else tuple(
                        record for item in batch for record in item["records"])
                kind, result, send_ns, receive_ns, send_cpu, receive_cpu = self._exchange(command, data)
                wakeups = []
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
                        if command == "append":
                            if kind != "ack" or not isinstance(result, tuple) or len(result) != 2 or type(result[0]) is not int or result[0] != len(data):
                                raise RuntimeError("incomplete durable recorder ACK")
                            self._metrics["ipc_acked"] += len(data)
                            self._metrics["ipc_batches"] += 1
                            # EWMA of the complete receive phase includes
                            # child storage, serialization and scheduling,
                            # not solely fsync. Only a confirmed ACK updates it.
                            self._append_receive_ewma_ns = (
                                (7 * self._append_receive_ewma_ns + receive_ns) // 8
                                if self._append_receive_ewma_ns else receive_ns
                            )
                            if self._collection_pressured:
                                self._collection_pressured = self._append_receive_ewma_ns > COLLECT_EXIT_PRESSURE_NS
                            else:
                                self._collection_pressured = self._append_receive_ewma_ns >= COLLECT_ENTER_PRESSURE_NS
                            if pressured:
                                self._metrics["ipc_pressure_collection_batches"] += 1
                                self._metrics["ipc_pressure_collection_records"] += len(data)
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
            self._last_status_reply = 0.
            self._append_receive_ewma_ns = 0
            self._collection_pressured = False
            self._collection_target = COLLECT_FAST_TARGET
            self._pipe = parent
            self._process = process
            self._generation += 1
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
                raise SpoolRecorderError("bounded recorder IPC queue full")
            previous_pending = self._pending_records
            self._pending.append({"records": records, "ticket": ticket, "deadline": monotonic() + self._ack_timeout,
                                  "enqueued_ns": monotonic_ns()})
            self._pending_records += count
            self._metrics["ipc_admitted"] += count
            self._metrics["ipc_submission_groups"] += 1
            self._metrics["ipc_max_submission_group"] = max(self._metrics["ipc_max_submission_group"], count)
            self._metrics["ipc_queue_highwater"] = max(
                self._metrics["ipc_queue_highwater"], self._pending_records + self._active_records)
            # Wake an idle owner or a collector reaching readiness. Further
            # submissions into an already-ready backlog need no notification.
            if previous_pending == 0 or previous_pending < self._collection_target <= self._pending_records:
                self._condition.notify()
        return ticket

    def admit_with_sequence(self, record: MarketDataRecord) -> tuple[bool, None]:
        # Compatibility API for synchronous callers. The independent watchdog
        # guarantees termination without relying on these waiting callers.
        ticket = self.submit_admission(record)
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
        with self._receipt_guard():
            if not self._condition.wait_for(
                lambda: self._fault_dispatches_inflight == 0,
                timeout=max(0, deadline - monotonic()),
            ):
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
            started = monotonic_ns()
            deadline = monotonic() + self._startup_timeout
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
        return {
            **self._snapshot.get("recorder", {}), **self._metrics,
            "enabled": not self._closed,
            "running": bool(process and process.is_alive() and self._ready.is_set() and not self._failed),
            "failed": self._failed is not None,
            "error": self._failed,
            "process_isolated": True,
            "process_pid": process.pid if process else None,
            "process_generation": self._generation,
            "ipc_pending": self._pending_records, "ipc_in_flight": self._active_records,
            "ipc_capacity": self._capacity,
            "ipc_append_receive_ewma_ns": self._append_receive_ewma_ns,
            "ipc_pressure_collection_active": self._collection_pressured,
            # Distinguish a successful IPC exchange from a new status sample.
            "status_age_seconds": max(0., monotonic() - self._last_status_reply) if self._last_status_reply else None,
            "ipc_last_reply_age_seconds": max(0., monotonic() - self._last_reply) if self._last_reply else None,
            "ipc_worker_alive": bool(self._io and self._io.is_alive()),
            "ipc_deadline_watchdog_alive": bool(self._watchdog and self._watchdog.is_alive()),
            "ipc_fault_notifications_in_flight": self._fault_dispatches_inflight,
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
