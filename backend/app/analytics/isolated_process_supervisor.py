"""Bounded, opt-in process isolation for non-critical analytics workloads.

The supervisor is deliberately not wired into the Shared Runner or IV scanner.
Callers submit only serializable analytics payloads; submission never waits for
worker capacity. Handlers execute in spawned child processes with independent
address-space and CPU-time limits. No broker, database, or application objects
are passed across the process boundary.
"""
from __future__ import annotations

from dataclasses import dataclass
from collections import deque
import importlib
import logging
import json
import math
import os
import multiprocessing as mp
from pathlib import Path
from multiprocessing.queues import Queue as ProcessQueue
import queue
import resource
import socket
import threading
import time
import uuid
from typing import Any

LOGGER = logging.getLogger("analytics.supervisor")


@dataclass(frozen=True)
class AnalyticsProcessBudget:
    queue_capacity: int = 256
    result_capacity: int = 256
    memory_limit_bytes: int = 512 * 1024 * 1024
    cpu_time_limit_seconds: int = 30
    restart_limit: int = 3
    restart_backoff_seconds: float = 1.0
    shutdown_timeout_seconds: float = 2.0
    startup_timeout_seconds: float = 5.0
    max_payload_bytes: int = 256 * 1024
    max_result_bytes: int = 256 * 1024
    # Opt-in for dedicated single-job services. This is an accepted-work
    # deadline, not a market-data age or strategy eligibility rule.
    job_wall_timeout_seconds: float | None = None

    def __post_init__(self) -> None:
        for name in ("queue_capacity", "result_capacity", "memory_limit_bytes",
                     "cpu_time_limit_seconds", "restart_limit", "max_payload_bytes", "max_result_bytes"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < (0 if name == "restart_limit" else 1):
                raise ValueError(f"{name} has an invalid value")
        for name in ("restart_backoff_seconds", "shutdown_timeout_seconds", "startup_timeout_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be finite and non-negative")
        wall = self.job_wall_timeout_seconds
        if wall is not None and (isinstance(wall, bool) or not isinstance(wall, (int, float))
                                 or not math.isfinite(wall) or wall <= 0):
            raise ValueError("job_wall_timeout_seconds must be finite and positive")
        if self.max_result_bytes < 512:
            raise ValueError("max_result_bytes must be at least 512 bytes for error envelopes")
        if wall is not None and self.max_result_bytes > 65536:
            raise ValueError("watchdog result packets must be <= 65536 bytes")


def _resolve_handler(path: str):
    module_name, separator, attribute = path.rpartition(":")
    if not separator or not module_name or not attribute:
        raise ValueError("handler_path must use 'module:callable' syntax")
    handler = getattr(importlib.import_module(module_name), attribute)
    if not callable(handler):
        raise TypeError("analytics handler is not callable")
    return handler


def _apply_child_limits(memory_limit_bytes: int, cpu_time_limit_seconds: int) -> None:
    # Limits apply only inside the isolated child. The parent and market-data
    # process never inherit or mutate their resource limits.
    resource.setrlimit(resource.RLIMIT_AS, (memory_limit_bytes, memory_limit_bytes))
    resource.setrlimit(
        resource.RLIMIT_CPU,
        (cpu_time_limit_seconds, cpu_time_limit_seconds + 1),
    )



# Child processes inherit the parent's environment under multiprocessing spawn.
# Remove DB configuration and common credential-bearing variables before importing
# an analytics handler. This is defense in depth, not an OS-level access boundary:
# hard-coded credentials, files, inherited descriptors and network access require
# separate controls (dedicated identity, filesystem/network policy, DB grants).
def _strip_inherited_database_environment() -> tuple[str, ...]:
    removed: list[str] = []
    exact = {
        "DATABASE_URL", "SQLALCHEMY_DATABASE_URI", "SQLALCHEMY_DATABASE_URL",
        "PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD",
        "MYSQL_HOST", "MYSQL_PORT", "MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PASSWORD",
        "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD",
    }
    sensitive_markers = (
        "SECRET", "PASSWORD", "TOKEN", "API_KEY", "PRIVATE_KEY",
        "CREDENTIAL", "AUTHORIZATION", "REDIS", "CACHE",
    )
    for key in tuple(os.environ):
        normalized = key.upper()
        if (
            normalized in exact
            or "DATABASE" in normalized
            or "SQLALCHEMY" in normalized
            or normalized.startswith(("PG", "POSTGRES_", "MYSQL_"))
            or normalized.endswith(("_DB", "_DB_URL", "_DATABASE_URL", "_SQL_URL"))
            or any(marker in normalized for marker in sensitive_markers)
        ):
            os.environ.pop(key, None)
            removed.append(key)
    return tuple(sorted(removed))

class _PacketResultReader:
    """Dedicated single-job result IPC; one atomic, nonblocking packet read.

    multiprocessing.Queue.get_nowait() can still block reading the body of a
    partially written frame after a child is killed. SOCK_SEQPACKET eliminates
    that failure mode. The spawned worker alone owns the sending endpoint.
    """

    def __init__(self, reader: socket.socket, limit: int):
        self.reader = reader
        self.limit = limit
        self.reader.setblocking(False)

    def get_nowait(self) -> bytes:
        try:
            packet, _, flags, _ = self.reader.recvmsg(self.limit + 1)
        except BlockingIOError:
            raise queue.Empty from None
        if not packet:  # peer closed; recovery fences any unresolved IDs
            raise queue.Empty
        if flags & socket.MSG_TRUNC or len(packet) > self.limit:
            raise ValueError("oversized analytics result packet")
        return packet

    def close(self) -> None:
        self.reader.close()


def _analytics_worker(
    handler_path: str,
    jobs: ProcessQueue,
    results: ProcessQueue | socket.socket,
    memory_limit_bytes: int,
    cpu_time_limit_seconds: int,
    max_result_bytes: int,
    cgroup_ready: Any,
    start_gate: Any,
    ready: Any,
) -> None:
    # First apply per-process limits, then pause. The parent moves this PID
    # into its dedicated cgroup before releasing the gate; imports and jobs
    # cannot run outside the configured CPU/memory bandwidth envelope.
    _apply_child_limits(memory_limit_bytes, cpu_time_limit_seconds)
    cgroup_ready.set()
    if not start_gate.wait(timeout=30.0):
        return
    _strip_inherited_database_environment()
    handler = _resolve_handler(handler_path)
    ready.set()
    while True:
        item = jobs.get()
        if item is None:
            return
        job_id, payload_json = item
        payload = json.loads(payload_json)
        started = time.monotonic_ns()
        try:
            value = handler(payload)
            envelope = {"job_id": job_id, "ok": True, "value": value, "duration_ns": time.monotonic_ns() - started}
            encoded = json.dumps(envelope, allow_nan=False, separators=(",", ":"))
        except BaseException as exc:
            encoded = json.dumps({"job_id": job_id, "ok": False, "error": f"{type(exc).__name__}: {exc}"[:500], "duration_ns": time.monotonic_ns() - started}, separators=(",", ":"))
        if len(encoded.encode("utf-8")) > max_result_bytes:
            encoded = json.dumps({
                "job_id": job_id, "ok": False,
                "error": "analytics result exceeds max_result_bytes",
                "duration_ns": time.monotonic_ns() - started,
            }, separators=(",", ":"))
        # Result backpressure blocks only this isolated child, never the feed.
        if isinstance(results, socket.socket):
            packet = encoded.encode("utf-8")
            if results.send(packet) != len(packet):
                raise RuntimeError("incomplete dedicated analytics result packet")
        else:
            results.put(encoded)




def _terminate_process_bounded(
    process: mp.Process,
    *,
    terminate_timeout_seconds: float = 1.0,
    kill_timeout_seconds: float = 1.0,
) -> None:
    """Reap an isolated child with TERM -> KILL escalation and a hard deadline.

    Never discard the process handle or release its cgroup/IPC ownership while
    the child may still be alive. A handler can install a SIGTERM handler or
    become stuck during import, so terminate() alone is not a sufficient fence.
    """
    if not process.is_alive():
        process.join(timeout=0)
        return
    try:
        process.terminate()
    except ProcessLookupError:
        # The child may exit between is_alive() and signal delivery.
        pass
    process.join(timeout=terminate_timeout_seconds)
    if process.is_alive():
        kill = getattr(process, "kill", None)
        if not callable(kill):
            raise RuntimeError("analytics worker survived terminate and process.kill is unavailable")
        try:
            kill()
        except ProcessLookupError:
            # Re-check through join/is_alive rather than treating the race as
            # proof of termination.
            pass
        process.join(timeout=kill_timeout_seconds)
    if process.is_alive():
        raise RuntimeError("analytics worker survived bounded TERM/KILL shutdown; retaining process ownership")



def _close_queue_without_waiting(channel: ProcessQueue | _PacketResultReader | None) -> None:
    """Close IPC without allowing a feeder-thread join to stall recovery/shutdown.

    Any accepted jobs still buffered at this point are fenced as unknown by the
    caller. Waiting for a multiprocessing feeder thread here can otherwise hang
    indefinitely when its pipe is full or its peer exited unexpectedly.
    """
    if channel is None:
        return
    # multiprocessing.Queue exposes feeder-thread controls; in-memory
    # queue.Queue test doubles do not. Apply each lifecycle hook only when the
    # concrete channel supports it, while preserving non-blocking shutdown.
    cancel_join = getattr(channel, "cancel_join_thread", None)
    if callable(cancel_join):
        cancel_join()
    close = getattr(channel, "close", None)
    if callable(close):
        close()

def _prepare_cgroup_v2_delegation(worker_cgroup_path: str) -> None:
    """Move the service into manager/ before enabling child controllers."""
    root = Path("/sys/fs/cgroup").resolve()
    worker = Path(worker_cgroup_path).resolve()
    if worker == root or root not in worker.parents or worker.name != "worker":
        raise ValueError("analytics worker cgroup must be the worker child of a delegated service cgroup")
    parent = worker.parent
    manager = parent / "manager"
    if not parent.is_dir():
        raise RuntimeError("delegated analytics service cgroup is unavailable")
    available = set((parent / "cgroup.controllers").read_text(encoding="ascii").split())
    if not {"cpu", "memory"}.issubset(available):
        raise RuntimeError("delegated analytics service cgroup lacks cpu or memory controllers")
    parent_procs = {int(v) for v in (parent / "cgroup.procs").read_text(encoding="ascii").split()}
    manager.mkdir(exist_ok=True)
    worker.mkdir(exist_ok=True)
    manager_procs = {int(v) for v in (manager / "cgroup.procs").read_text(encoding="ascii").split()}
    worker_procs = {int(v) for v in (worker / "cgroup.procs").read_text(encoding="ascii").split()}
    current_pid = os.getpid()
    if current_pid not in manager_procs:
        if parent_procs != {current_pid}:
            raise RuntimeError("delegated analytics parent must contain only the service PID before manager placement")
        if manager_procs:
            raise RuntimeError("analytics manager cgroup must be empty before service placement")
        (manager / "cgroup.procs").write_text(str(current_pid), encoding="ascii")
    elif parent_procs:
        raise RuntimeError("analytics service PID is in manager but delegated parent is not empty")
    if worker_procs:
        raise RuntimeError("analytics worker cgroup must be empty before service startup")
    enabled = {v.lstrip("+") for v in (parent / "cgroup.subtree_control").read_text(encoding="ascii").split()}
    missing = {"cpu", "memory"} - enabled
    if missing:
        (parent / "cgroup.subtree_control").write_text(" ".join("+" + v for v in sorted(missing)), encoding="ascii")
    remaining = (parent / "cgroup.procs").read_text(encoding="ascii").strip()
    manager_after = {int(v) for v in (manager / "cgroup.procs").read_text(encoding="ascii").split()}
    enabled_after = {v.lstrip("+") for v in (parent / "cgroup.subtree_control").read_text(encoding="ascii").split()}
    if remaining or current_pid not in manager_after:
        raise RuntimeError("analytics manager/parent cgroup placement did not settle safely")
    if not {"cpu", "memory"}.issubset(enabled_after):
        raise RuntimeError("analytics cpu and memory controllers could not be enabled")


def _place_child_in_cgroup_v2(pid: int, cgroup_path: str, *, memory_limit_bytes: int, cpu_quota_us: int, cpu_period_us: int) -> None:
    """Apply hard cgroup-v2 memory and CPU bandwidth limits before admission."""
    root = Path("/sys/fs/cgroup").resolve()
    target = Path(cgroup_path).resolve()
    if target == root or root not in target.parents:
        raise ValueError("analytics cgroup path must be a child of /sys/fs/cgroup")
    required = (target / "cgroup.procs", target / "memory.max", target / "cpu.max")
    parent_control = target.parent / "cgroup.subtree_control"
    if not target.is_dir() or any(not item.exists() for item in required) or not parent_control.exists():
        raise RuntimeError("analytics cgroup-v2 directory/controllers are unavailable")
    # cgroup.subtree_control on the parent is what enables controllers for
    # this leaf. cgroup.controllers on the leaf only describes controllers
    # available to its children, so it is not the correct enforcement check.
    enabled_controllers = {token.lstrip("+") for token in parent_control.read_text(encoding="ascii").split()}
    if not {"cpu", "memory"}.issubset(enabled_controllers):
        raise RuntimeError("analytics cgroup-v2 parent must enable cpu and memory controllers")
    # Never change limits on a shared/populated cgroup. The configured path
    # must be a dedicated leaf reserved for this isolated worker.
    if (target / "cgroup.procs").read_text(encoding="ascii").strip():
        raise RuntimeError("analytics cgroup-v2 leaf must be empty before worker placement")
    (target / "memory.max").write_text(str(memory_limit_bytes), encoding="ascii")
    (target / "cpu.max").write_text(f"{cpu_quota_us} {cpu_period_us}", encoding="ascii")
    (target / "cgroup.procs").write_text(str(pid), encoding="ascii")

class IsolatedAnalyticsProcessSupervisor:
    """One bounded analytics child; intentionally independent of feed workers."""

    def __init__(
        self,
        handler_path: str,
        *,
        budget: AnalyticsProcessBudget | None = None,
        enabled: bool = False,
        process_name: str = "isolated-options-analytics",
        cgroup_path: str | None = None,
        require_cgroup: bool = False,
        cpu_quota_us: int = 50_000,
        cpu_period_us: int = 100_000,
    ) -> None:
        if not isinstance(handler_path, str) or ":" not in handler_path:
            raise ValueError("handler_path must use 'module:callable' syntax")
        self.handler_path = handler_path
        self.budget = budget or AnalyticsProcessBudget()
        self.enabled = bool(enabled)
        self.process_name = process_name
        self.cgroup_path = cgroup_path
        self.require_cgroup = bool(require_cgroup)
        if isinstance(cpu_quota_us, bool) or not isinstance(cpu_quota_us, int) or cpu_quota_us < 1:
            raise ValueError("cpu_quota_us must be a positive integer")
        if isinstance(cpu_period_us, bool) or not isinstance(cpu_period_us, int) or cpu_period_us < 1:
            raise ValueError("cpu_period_us must be a positive integer")
        if cpu_quota_us > cpu_period_us:
            raise ValueError("cpu_quota_us cannot exceed cpu_period_us")
        if self.require_cgroup and not self.cgroup_path:
            raise ValueError("cgroup_path is required for production analytics isolation")
        if self.cgroup_path and Path(self.cgroup_path).name != "worker":
            raise ValueError("cgroup_path must identify the worker leaf under the delegated service cgroup")
        self.cpu_quota_us = cpu_quota_us
        self.cpu_period_us = cpu_period_us
        self._ctx = mp.get_context("spawn")
        self._jobs: ProcessQueue | None = None
        self._results: ProcessQueue | _PacketResultReader | None = None
        self._process: mp.Process | None = None
        self._lock = threading.Lock()
        self._lifecycle = threading.RLock()
        self._starting = False
        self._startup_stage = "idle"
        self._startup_attempts = self._startup_failures = 0
        self._startup_last_ns = self._startup_max_ns = 0
        self._started = False
        self._ever_started = False
        self._restart_authorized = False
        self._stopping = False
        self._restart_count = 0
        self._last_restart_monotonic = 0.0
        self._submitted = 0
        self._rejected_full = 0
        self._rejected_disabled = 0
        self._worker_errors = 0
        self._watchdog_timeouts = 0
        self._watchdog_quarantined = False
        self._outstanding: dict[str, float] = {}
        self._terminal_results: deque[dict[str, Any]] = deque()

    def _startup_progress(self, stage: str) -> None:
        with self._lock:
            self._startup_stage = stage

    def start(self) -> bool:
        # Serialize ownership changes, not ordinary submission or snapshot.
        with self._lifecycle:
            with self._lock:
                if not self.enabled or self._stopping:
                    return False
                if self._process is not None and self._process.is_alive():
                    # Liveness alone is not a readiness handshake. In
                    # particular, an unreaped failed startup must stay fenced.
                    return self._started and not self._watchdog_quarantined
                if self._ever_started and not self._restart_authorized:
                    return False
                if self._restart_count > self.budget.restart_limit:
                    return False
                old_process = self._process
                old_jobs, old_results = self._jobs, self._results
                self._process = None
                self._jobs = self._results = None
                self._started = False
                self._starting = True
                self._startup_stage = "allocating"
                self._startup_attempts += 1
            started_ns = time.monotonic_ns()
            jobs = results = process = reader = result_sender = None
            try:
                if old_process is not None:
                    close = getattr(old_process, "close", None)
                    if callable(close):
                        close()
                for channel in (old_jobs, old_results):
                    _close_queue_without_waiting(channel)
                jobs = self._ctx.Queue(maxsize=self.budget.queue_capacity)
                if self.budget.job_wall_timeout_seconds is not None:
                    reader, result_sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
                    results = _PacketResultReader(reader, self.budget.max_result_bytes)
                else:
                    results = self._ctx.Queue(maxsize=self.budget.result_capacity)
                cgroup_ready = self._ctx.Event()
                start_gate = self._ctx.Event()
                ready = self._ctx.Event()
                process = self._ctx.Process(
                    target=_analytics_worker,
                    name=self.process_name,
                    args=(
                        self.handler_path, jobs,
                        result_sender if result_sender is not None else results,
                        self.budget.memory_limit_bytes,
                        self.budget.cpu_time_limit_seconds,
                        self.budget.max_result_bytes,
                        cgroup_ready, start_gate, ready,
                    ),
                    daemon=True,
                )
                self._startup_progress("spawn")
                process.start()
                if result_sender is not None:
                    result_sender.close()
                    result_sender = None
                self._startup_progress("cgroup_barrier")
                if not cgroup_ready.wait(timeout=self.budget.startup_timeout_seconds):
                    raise RuntimeError("analytics worker did not reach the cgroup placement barrier")
                self._startup_progress("cgroup_placement")
                if self.cgroup_path:
                    _place_child_in_cgroup_v2(process.pid, self.cgroup_path, memory_limit_bytes=self.budget.memory_limit_bytes, cpu_quota_us=self.cpu_quota_us, cpu_period_us=self.cpu_period_us)
                elif self.require_cgroup:
                    raise RuntimeError("analytics cgroup-v2 isolation is required but not configured")
                self._startup_progress("handler_readiness")
                start_gate.set()
                if not ready.wait(timeout=self.budget.startup_timeout_seconds) or not process.is_alive():
                    raise RuntimeError("analytics worker did not become ready before startup timeout")
            except BaseException:
                if result_sender is not None:
                    result_sender.close()
                if reader is not None and results is None:
                    reader.close()
                try:
                    if process is not None and process.pid is not None:
                        _terminate_process_bounded(process)
                except BaseException as cleanup_error:
                    # Retain exclusive ownership; never admit jobs to or
                    # overlap a failed, unreaped generation.
                    with self._lock:
                        self._process, self._jobs, self._results = process, jobs, results
                        self._startup_stage = "cleanup_failed"
                    raise RuntimeError(
                        "analytics startup failed and its child could not be reaped"
                    ) from cleanup_error
                else:
                    if process is not None:
                        process.close()
                    _close_queue_without_waiting(jobs)
                    _close_queue_without_waiting(results)
                finally:
                    with self._lock:
                        self._restart_authorized = False
                        self._starting = False
                        self._startup_failures += 1
                        if self._startup_stage != "cleanup_failed":
                            self._startup_stage = "failed"
                        self._startup_last_ns = time.monotonic_ns() - started_ns
                        self._startup_max_ns = max(self._startup_max_ns, self._startup_last_ns)
                raise
            with self._lock:
                self._process, self._jobs, self._results = process, jobs, results
                self._started = True
                self._starting = False
                self._startup_stage = "ready"
                self._startup_last_ns = time.monotonic_ns() - started_ns
                self._startup_max_ns = max(self._startup_max_ns, self._startup_last_ns)
                self._ever_started = True
                self._restart_authorized = False
                self._last_restart_monotonic = time.monotonic()
                return True

    def submit(self, payload: dict[str, Any]) -> str | None:
        """Enqueue without waiting; return None when disabled/full/unhealthy."""
        if not isinstance(payload, dict):
            raise TypeError("analytics payload must be a dictionary")
        payload_json = json.dumps(payload, allow_nan=False, separators=(",", ":"))
        if len(payload_json.encode("utf-8")) > self.budget.max_payload_bytes:
            raise ValueError("analytics payload exceeds max_payload_bytes")
        job_id = uuid.uuid4().hex
        with self._lock:
            if not self.enabled or not self._started or self._stopping or self._watchdog_quarantined:
                self._rejected_disabled += 1
                return None
            process, jobs, results = self._process, self._jobs, self._results
            if process is None or not process.is_alive() or jobs is None:
                self._rejected_disabled += 1
                return None
            if self.budget.job_wall_timeout_seconds is not None and self._outstanding:
                # The deadline is meaningful for one active job. Enforce
                # this in the supervisor, not just the Unix service ingress.
                self._rejected_full += 1
                return None
            try:
                jobs.put_nowait((job_id, payload_json))
            except queue.Full:
                self._rejected_full += 1
                return None
            self._outstanding[job_id] = time.monotonic()
            self._submitted += 1
        return job_id

    def poll_results(self, limit: int = 100) -> list[dict[str, Any]]:
        """Drain bounded worker results and explicit terminal outcomes."""
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 10000:
            raise ValueError("limit must be between 1 and 10000")
        found: list[dict[str, Any]] = []
        with self._lock:
            while self._terminal_results and len(found) < limit:
                found.append(self._terminal_results.popleft())
            results = None if self._watchdog_quarantined else self._results
        while results is not None and len(found) < limit:
            try:
                raw = results.get_nowait()
            except queue.Empty:
                break
            except Exception:
                # If a later IPC read fails after earlier envelopes were
                # consumed, put those already-decoded outcomes back before
                # propagating the channel error. Otherwise the caller loses
                # results that were retired from the outstanding ledger.
                with self._lock:
                    self._terminal_results.extendleft(reversed(found))
                raise
            try:
                item = json.loads(raw)
                if not isinstance(item, dict) or not isinstance(item.get("job_id"), str):
                    raise ValueError("invalid analytics result envelope")
            except Exception as exc:
                item = {"job_id": None, "ok": False, "error": f"invalid worker result: {type(exc).__name__}: {exc}"[:500]}
            with self._lock:
                job_id = item.get("job_id")
                known_job = isinstance(job_id, str) and job_id in self._outstanding
                valid_terminal = (
                    item.get("ok") is True
                    or (
                        item.get("ok") is False
                        and item.get("outcome") in (None, "failed", "unknown")
                    )
                )
                if known_job and not valid_terminal:
                    # Do not silently retire an accepted job on a malformed
                    # worker envelope. Its computation outcome is unknowable;
                    # publish an explicit terminal-unknown record so callers
                    # can account for it and the outstanding ledger stays exact.
                    item = {
                        "job_id": job_id,
                        "ok": False,
                        "outcome": "unknown",
                        "error": "invalid analytics worker terminal envelope; outcome unknown",
                        "protocol_error": True,
                    }
                    self._outstanding.pop(job_id, None)
                    self._worker_errors += 1
                elif known_job:
                    self._outstanding.pop(job_id, None)
                    if item.get("ok") is False:
                        self._worker_errors += 1
                else:
                    # Foreign IDs are protocol faults, not completion of any
                    # accepted job. Keep the accepted-job ledger untouched and
                    # label the envelope so service-level terminal counters do
                    # not count it against accepted work.
                    self._worker_errors += 1
                    item = {
                        **item,
                        "ok": False,
                        "outcome": "unknown",
                        "protocol_error": True,
                        "accepted_job": False,
                        "error": "worker returned a result for an unrecognized job ID",
                    }
            found.append(item)
        return found

    def _fence_unresolved_jobs_locked(self, reason: str) -> None:
        """Report uncertain outcomes instead of silently replaying/dropping jobs."""
        for job_id in tuple(self._outstanding):
            self._terminal_results.append({"job_id": job_id, "ok": False, "outcome": "unknown", "error": reason})
        self._outstanding.clear()

    def _expire_overdue_work(self) -> None:
        limit = self.budget.job_wall_timeout_seconds
        if limit is None:
            return
        with self._lock:
            if not self.enabled or self._stopping:
                return
            overdue = bool(self._outstanding) and time.monotonic() - min(self._outstanding.values()) >= limit
            if not overdue and not self._watchdog_quarantined:
                return
            # Quarantine before TERM/KILL. A failed reap must keep ownership,
            # refuse every admission and never start an overlapping child.
            if not self._watchdog_quarantined:
                self._watchdog_timeouts += 1
                self._worker_errors += 1
                LOGGER.warning("isolated analytics accepted-work deadline exceeded; quarantining worker")
            self._watchdog_quarantined = True
            self._started = False
            process = self._process
            if process is not None:
                _terminate_process_bounded(process)
            # At this point the child is proved dead. Do not read its old
            # result channel: termination may have interrupted a packet.
            self._fence_unresolved_jobs_locked(
                "analytics job wall deadline exceeded; outcome unknown; job was not replayed"
            )
            old_jobs, old_results = self._jobs, self._results
            self._jobs = self._results = None
            self._process = None
            self._watchdog_quarantined = False
        for channel in (old_jobs, old_results):
            _close_queue_without_waiting(channel)

    def recover_if_needed(self) -> bool:
        """Fence unresolved work, then restart within a bounded restart budget."""
        with self._lifecycle:
            return self._recover_serialized()

    def _recover_serialized(self) -> bool:
        with self._lock:
            # Watchdog quarantine must still be allowed to retry reaping.
            if (self._process is not None and self._process.is_alive()
                    and not self._started and not self._watchdog_quarantined):
                return False
        # An optional dedicated-work watchdog handles an alive but wedged
        # process, including non-CPU hangs that RLIMIT_CPU cannot detect.
        self._expire_overdue_work()
        # A result can arrive after the service's normal drain but before
        # recovery starts. Preserve every drained envelope for the service's
        # next accounting pass instead of silently discarding it here.
        try:
            drained_results = self.poll_results(limit=self.budget.result_capacity)
        except Exception as exc:
            # A dead worker plus an unreadable result channel cannot provide
            # trustworthy completion evidence. Fence accepted work as unknown,
            # detach the broken IPC pair, and keep recovery bounded. If the
            # worker is still alive, retain ownership and let the caller retry:
            # killing a live worker merely because one poll failed is unsafe.
            with self._lock:
                process = self._process
                if process is not None and process.is_alive():
                    raise
                if not self.enabled or self._stopping:
                    return False
                self._worker_errors += 1
                self._fence_unresolved_jobs_locked(
                    "analytics worker result channel failed after worker exit; outcome unknown; job was not replayed"
                )
                self._started = False
                old_jobs, old_results = self._jobs, self._results
                self._jobs = None
                self._results = None
                restart_allowed = (
                    self._restart_count < self.budget.restart_limit
                    and time.monotonic() - self._last_restart_monotonic >= self.budget.restart_backoff_seconds
                )
                if restart_allowed:
                    self._restart_count += 1
                    self._last_restart_monotonic = time.monotonic()
                    self._restart_authorized = True
            for channel in (old_jobs, old_results):
                _close_queue_without_waiting(channel)
            if not restart_allowed:
                LOGGER.error("analytics result IPC failed during recovery; accepted jobs fenced as unknown (%s)", type(exc).__name__)
                return False
            return self.start()
        if drained_results:
            with self._lock:
                self._terminal_results.extend(drained_results)
        with self._lock:
            process = self._process
            if not self.enabled or self._stopping:
                return False
            if process is not None and process.is_alive():
                return True
            self._fence_unresolved_jobs_locked("analytics worker exited before result delivery; outcome unknown; job was not replayed")
            self._started = False
            if self._restart_count >= self.budget.restart_limit:
                return False
            if time.monotonic() - self._last_restart_monotonic < self.budget.restart_backoff_seconds:
                return False
            self._restart_count += 1
            self._last_restart_monotonic = time.monotonic()
            self._restart_authorized = True
            old_jobs, old_results = self._jobs, self._results
            self._jobs = None
            self._results = None
        for channel in (old_jobs, old_results):
            _close_queue_without_waiting(channel)
        return self.start()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            process = self._process
            jobs, results = self._jobs, self._results
            return {
                "enabled": self.enabled,
                "started": self._started,
                "starting": self._starting,
                "startup_stage": self._startup_stage,
                "startup_attempts": self._startup_attempts,
                "startup_failures": self._startup_failures,
                "startup_last_ms": round(self._startup_last_ns / 1e6, 3),
                "startup_max_ms": round(self._startup_max_ns / 1e6, 3),
                "stopping": self._stopping,
                "worker_alive": bool(process is not None and process.is_alive()),
                "worker_pid": process.pid if process is not None and process.is_alive() else None,
                "queue_depth": self._safe_qsize(jobs),
                "result_depth": self._safe_qsize(results),
                "queue_capacity": self.budget.queue_capacity,
                "result_capacity": self.budget.result_capacity,
                "memory_limit_bytes": self.budget.memory_limit_bytes,
                "cpu_time_limit_seconds": self.budget.cpu_time_limit_seconds,
                "job_wall_timeout_seconds": self.budget.job_wall_timeout_seconds,
                "result_transport": "UNIX_SEQPACKET" if self.budget.job_wall_timeout_seconds is not None else "PROCESS_QUEUE",
                "watchdog_timeouts": self._watchdog_timeouts,
                "watchdog_quarantined": self._watchdog_quarantined,
                "oldest_outstanding_seconds": (
                    round(max(0.0, time.monotonic() - min(self._outstanding.values())), 3)
                    if self._outstanding else None
                ),
                "max_payload_bytes": self.budget.max_payload_bytes,
                "max_result_bytes": self.budget.max_result_bytes,
                "cgroup_path_configured": bool(self.cgroup_path),
                "require_cgroup": self.require_cgroup,
                "cpu_quota_us": self.cpu_quota_us,
                "cpu_period_us": self.cpu_period_us,
                "startup_timeout_seconds": self.budget.startup_timeout_seconds,
                "submitted": self._submitted,
                "rejected_full": self._rejected_full,
                "rejected_disabled_or_unhealthy": self._rejected_disabled,
                "worker_errors": self._worker_errors,
                "restart_count": self._restart_count,
                "restart_limit": self.budget.restart_limit,
                "outstanding_jobs": len(self._outstanding),
                "terminal_results_pending": len(self._terminal_results),
            }

    @staticmethod
    def _safe_qsize(value: ProcessQueue | _PacketResultReader | None) -> int | None:
        if value is None:
            return 0
        try:
            return value.qsize()
        except (NotImplementedError, OSError, AttributeError):
            # A closed or partially torn-down IPC handle may not expose qsize.
            # Diagnostics should degrade to unknown rather than break recovery.
            return None

    def stop(self, timeout: float | None = None) -> None:
        timeout = self.budget.shutdown_timeout_seconds if timeout is None else timeout
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and non-negative")
        deadline = time.monotonic() + timeout
        if not self._lifecycle.acquire(timeout=timeout):
            raise TimeoutError("analytics lifecycle busy during shutdown")
        try:
            self._stop_serialized(max(0., deadline-time.monotonic()))
        finally:
            self._lifecycle.release()

    def _stop_serialized(self, timeout: float) -> None:
        with self._lock:
            self._stopping = True
            process, jobs, results = self._process, self._jobs, self._results
        if process is not None and process.is_alive():
            try:
                jobs.put(None, timeout=min(timeout, 0.1))
            except (queue.Full, OSError, ValueError):
                pass
            process.join(timeout=timeout)
            if process.is_alive():
                _terminate_process_bounded(process)
        # Preserve any results flushed before worker exit for the caller.
        # poll_results() removes completed job IDs from outstanding state, so
        # discarding its return value here would silently lose successful work
        # during graceful shutdown. Keep completed results ahead of unknown
        # outcomes generated for jobs that did not finish.
        try:
            drained_results = self.poll_results(limit=self.budget.result_capacity)
        except Exception as exc:
            # Shutdown must remain bounded even when the result IPC channel is
            # broken. Leave accepted jobs outstanding so the common fencing
            # path below records them as unknown instead of losing accounting.
            LOGGER.error(
                "analytics result drain failed during shutdown; unresolved jobs will be fenced: %s",
                type(exc).__name__,
            )
            drained_results = []
        with self._lock:
            self._terminal_results.extend(drained_results)
            self._started = False
            if self._outstanding:
                self._fence_unresolved_jobs_locked("analytics supervisor stopped before result delivery; outcome unknown; job was not replayed")
            self._process = None
            self._jobs = None
            self._results = None
        for channel in (jobs, results):
            _close_queue_without_waiting(channel)
        with self._lock:
            self._stopping = False
