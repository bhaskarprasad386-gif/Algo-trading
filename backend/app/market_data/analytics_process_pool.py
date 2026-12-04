"""Bounded process isolation for CPU-heavy, read-only market analytics.

This pool is deliberately not used by the live feed or IV Skew Flip signal path.
Callers opt in explicitly from an already-isolated consumer lane. Submitted
functions and arguments must be pickleable; broker sockets and live runner
objects must never cross this boundary.
"""
from __future__ import annotations

from concurrent.futures import Future, ProcessPoolExecutor
from multiprocessing import get_context
from math import isfinite
from threading import BoundedSemaphore, Lock
from time import monotonic, monotonic_ns, sleep
from typing import Any, Callable


class BoundedAnalyticsProcessPool:
    """A bounded ProcessPoolExecutor facade with non-blocking admission."""

    def __init__(self, *, max_workers: int = 2, max_pending: int | None = None) -> None:
        if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
            raise ValueError("max_workers must be a positive integer")
        pending = max_workers if max_pending is None else max_pending
        if isinstance(pending, bool) or not isinstance(pending, int) or pending < 1:
            raise ValueError("max_pending must be a positive integer")
        self._max_workers = max_workers
        self._max_pending = pending
        self._slots = BoundedSemaphore(pending)
        self._lock = Lock()
        # Spawn avoids forking a live, multi-threaded ASGI/broker process.
        self._executor = ProcessPoolExecutor(
            max_workers=max_workers,
            mp_context=get_context("spawn"),
        )
        self._closed = False
        self._submitted = 0
        self._completed = 0
        self._failed = 0
        self._rejected = 0
        self._in_flight = 0
        self._max_in_flight = 0
        self._last_latency_ns = 0
        self._max_latency_ns = 0
        self._total_latency_ns = 0
        self._latency_samples = 0

    def submit(self, function: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Future | None:
        """Submit without waiting; return None only when admission is saturated.

        A closed executor is a lifecycle error, not backpressure. Raising keeps
        consumer workers from retrying the same record forever after shutdown.
        """
        if not callable(function):
            raise TypeError("analytics function must be callable")
        with self._lock:
            if self._closed:
                self._rejected += 1
                raise RuntimeError("analytics process pool is closed")
            if not self._slots.acquire(blocking=False):
                self._rejected += 1
                return None
            try:
                future = self._executor.submit(function, *args, **kwargs)
            except Exception:
                self._slots.release()
                self._failed += 1
                raise
            self._submitted += 1
            self._in_flight += 1
            self._max_in_flight = max(self._max_in_flight, self._in_flight)
            submitted_at_ns = monotonic_ns()
        future.add_done_callback(lambda completed: self._on_done(completed, submitted_at_ns))
        return future

    def _on_done(self, future: Future, submitted_at_ns: int) -> None:
        elapsed_ns = max(0, monotonic_ns() - submitted_at_ns)
        with self._lock:
            self._last_latency_ns = elapsed_ns
            self._max_latency_ns = max(self._max_latency_ns, elapsed_ns)
            self._total_latency_ns += elapsed_ns
            self._latency_samples += 1
            self._in_flight = max(0, self._in_flight - 1)
            if future.cancelled() or future.exception() is not None:
                self._failed += 1
            else:
                self._completed += 1
        self._slots.release()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "status": "CLOSED" if self._closed else "RUNNING",
                "isolation": "PROCESS",
                "max_workers": self._max_workers,
                "max_pending": self._max_pending,
                "submitted": self._submitted,
                "completed": self._completed,
                "failed": self._failed,
                "rejected": self._rejected,
                "in_flight": self._in_flight,
                "max_in_flight": self._max_in_flight,
                "last_completion_latency_ns": self._last_latency_ns,
                "max_completion_latency_ns": self._max_latency_ns,
                "average_completion_latency_ns": (
                    self._total_latency_ns / self._latency_samples
                    if self._latency_samples else 0.0
                ),
            }

    def wait_for_idle(self, *, timeout_seconds: float = 5.0) -> bool:
        """Wait at most the supplied budget for all admitted process jobs to finish."""
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
            raise ValueError("timeout_seconds must be a finite non-negative number")
        timeout = float(timeout_seconds)
        if not isfinite(timeout) or timeout < 0:
            raise ValueError("timeout_seconds must be a finite non-negative number")
        deadline = monotonic() + timeout
        while True:
            with self._lock:
                if self._in_flight == 0:
                    return True
            remaining = deadline - monotonic()
            if remaining <= 0:
                return False
            sleep(min(0.01, remaining))

    def shutdown(self, *, wait: bool = True, cancel_futures: bool = True) -> None:
        """Close admission and delegate shutdown to ProcessPoolExecutor.

        wait=False is a bounded caller-side shutdown, not a hard process
        kill: already-running child jobs may continue until they return, and
        cancel_futures only cancels work that has not started. Python does
        not provide a safe per-job kill primitive for ProcessPoolExecutor.
        The Python interpreter may still wait for pending executor work during
        process exit, so this is not a substitute for an external supervisor's
        hard process deadline. Callers should stop submissions, use
        wait_for_idle() with a finite
        budget, then request shutdown and report any remaining in-flight work.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._executor.shutdown(wait=wait, cancel_futures=cancel_futures)


__all__ = ["BoundedAnalyticsProcessPool"]
