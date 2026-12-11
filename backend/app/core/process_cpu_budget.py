"""Bounded cooperative CPU pacing for isolated worker and API processes."""
from __future__ import annotations

from math import isfinite
from time import monotonic_ns, process_time_ns


class ProcessCPUBudget:
    """Cooperative process CPU token bucket, checked between durable pages.

    Account for process CPU (including its other threads), not wall time.
    A page may overshoot its allowance; debt is repaid before reading the
    next page. Bounded interruptible wait slices let watchdogs and shutdown
    progress. For untrusted or non-returning user code, use an OS CPU quota
    and watchdog: this controller is not a hard cgroup or preemption limit.
    """

    MIN_WAIT_SECONDS = .005
    MAX_WAIT_SECONDS = .1
    BURST_WALL_SECONDS = .5

    def __init__(self, fraction: float):
        if (type(fraction) not in (int, float) or not isfinite(fraction)
                or not .05 <= fraction <= 1.0):
            raise ValueError("process CPU fraction must be finite in .05..1")
        self.fraction = float(fraction)
        self._capacity_ns = self.fraction * self.BURST_WALL_SECONDS * 1e9
        self._credit_ns = self._capacity_ns
        self._wall_ns = monotonic_ns()
        self._cpu_ns = process_time_ns()
        self._elapsed_ns = self._used_ns = self._pause_ns = self._pauses = 0

    def delay_seconds(self) -> float:
        wall, cpu = monotonic_ns(), process_time_ns()
        elapsed, used = max(0, wall-self._wall_ns), max(0, cpu-self._cpu_ns)
        self._wall_ns, self._cpu_ns = wall, cpu
        self._elapsed_ns += elapsed
        self._used_ns += used
        self._credit_ns = min(self._capacity_ns, self._credit_ns + elapsed*self.fraction - used)
        if self._credit_ns >= 0:
            return 0.0
        # Avoid a tight sequence of microsecond wakeups while repaying
        # the bookkeeping CPU itself. A small oversleep is safe and bounded.
        delay = min(self.MAX_WAIT_SECONDS,
                    max(self.MIN_WAIT_SECONDS, -self._credit_ns / (self.fraction*1e9)))
        self._pauses += 1
        self._pause_ns += int(delay*1e9)
        return delay

    def snapshot(self) -> dict:
        return {
            "fraction_of_one_core": self.fraction,
            "process_cpu_ns": self._used_ns,
            "elapsed_wall_ns": self._elapsed_ns,
            "pause_requests": self._pauses,
            "requested_pause_ns": self._pause_ns,
            "cpu_debt_ns": max(0, int(-self._credit_ns)),
        }
