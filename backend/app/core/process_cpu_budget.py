"""Bounded cooperative CPU pacing for isolated worker and API processes."""
from __future__ import annotations

from math import isfinite
from time import monotonic_ns, process_time_ns
from typing import Callable


def read_linux_cpu_pressure() -> float:
    """Bounded read of Linux host CPU PSI 'some avg10' (percent stalled).

    No disk scan, network, privilege, or feed-owner callback. Missing or
    malformed telemetry is not evidence of spare CPU.
    """
    with open("/proc/pressure/cpu", "rb") as stream:
        raw = stream.read(4097)
    if len(raw) > 4096:
        raise ValueError("CPU pressure sample exceeds bound")
    for line in raw.decode("ascii").splitlines():
        fields = line.split()
        if not fields or fields[0] != "some":
            continue
        values = [field[6:] for field in fields[1:] if field.startswith("avg10=")]
        if len(values) == 1:
            pressure = float(values[0])
            if isfinite(pressure) and 0 <= pressure <= 100:
                return pressure
        break
    raise ValueError("invalid CPU pressure sample")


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
    PRESSURE_SAMPLE_NS = 1_000_000_000
    PRESSURE_HIGH = 10.0
    PRESSURE_LOW = 2.0
    HEALTHY_SAMPLES_TO_RECOVER = 3

    def __init__(self, fraction: float, *, min_fraction: float | None = None,
                 pressure_reader: Callable[[], float] | None = None, shared_client=None):
        if (type(fraction) not in (int, float) or not isfinite(fraction)
                or not .05 <= fraction <= 1.0):
            raise ValueError("process CPU fraction must be finite in .05..1")
        if min_fraction is not None and (
            type(min_fraction) not in (int, float) or not isfinite(min_fraction)
            or not .05 <= min_fraction <= fraction
        ):
            raise ValueError("adaptive minimum CPU fraction must be in .05..configured maximum")
        if shared_client is not None and (
            min_fraction is None or abs(shared_client.limit.floor / 10_000 - min_fraction) > 1e-12
            or abs(shared_client.limit.ceiling / 10_000 - fraction) > 1e-12
            or pressure_reader is not None
        ):
            raise ValueError("shared CPU slot floor and ceiling must match process budget")
        self._shared_client = shared_client
        self._demand = 0
        self._shared_next_ns = 0
        self.max_fraction = float(fraction)
        self.min_fraction = float(min_fraction) if min_fraction is not None else None
        self._pressure_reader = pressure_reader if pressure_reader is not None else read_linux_cpu_pressure
        self._pressure_next_ns = 0
        self._pressure_pct = None
        self._pressure_state = "SHARED" if shared_client is not None else ("FIXED" if min_fraction is None else "STARTING")
        self._healthy_samples = self._pressure_samples = self._pressure_failures = self._budget_changes = 0
        # Start conservatively. Never grant startup credit at the ceiling
        # before validated pressure evidence has allowed recovery.
        self.fraction = self.min_fraction if self.min_fraction is not None else self.max_fraction
        self._capacity_ns = self.fraction * self.BURST_WALL_SECONDS * 1e9
        self._credit_ns = self._capacity_ns
        self._wall_ns = monotonic_ns()
        self._cpu_ns = process_time_ns()
        self._elapsed_ns = self._used_ns = self._pause_ns = self._pauses = 0

    def _adjust_fraction(self, fraction: float) -> None:
        if fraction == self.fraction:
            return
        self.fraction = fraction
        self._capacity_ns = fraction * self.BURST_WALL_SECONDS * 1e9
        # Reducing or increasing a budget must not erase debt or mint
        # burst credit. Only elapsed wall time can replenish the bucket.
        self._credit_ns = min(self._credit_ns, self._capacity_ns)
        self._budget_changes += 1

    def _sample_pressure(self, now_ns: int) -> None:
        if self.min_fraction is None or now_ns < self._pressure_next_ns:
            return
        self._pressure_next_ns = now_ns + self.PRESSURE_SAMPLE_NS
        self._pressure_samples += 1
        try:
            value = self._pressure_reader()
            if type(value) not in (int, float) or not isfinite(value) or not 0 <= value <= 100:
                raise ValueError("invalid CPU pressure")
        except (OSError, ValueError, UnicodeError):
            self._pressure_failures += 1
            self._pressure_pct = None
            self._pressure_state = "UNAVAILABLE"
            self._healthy_samples = 0
            self._adjust_fraction(self.min_fraction)
            return
        self._pressure_pct = float(value)
        if value >= self.PRESSURE_HIGH:
            self._pressure_state = "PRESSURED"
            self._healthy_samples = 0
            self._adjust_fraction(self.min_fraction)
        elif value <= self.PRESSURE_LOW:
            self._pressure_state = "HEALTHY"
            self._healthy_samples += 1
            if self._healthy_samples >= self.HEALTHY_SAMPLES_TO_RECOVER:
                self._healthy_samples = 0
                step = (self.max_fraction - self.min_fraction) / 4
                self._adjust_fraction(min(self.max_fraction, self.fraction + step))
        else:
            self._pressure_state = "HOLD"
            self._healthy_samples = 0

    def set_demand(self, demand: int) -> None:
        """Coarse work pressure: 0 idle, 1 work, 2/3 growing backlog."""
        if type(demand) is not int or not 0 <= demand <= 3:
            raise ValueError("invalid shared CPU demand")
        self._demand = demand

    def _sample_shared(self, now_ns: int) -> None:
        client = self._shared_client
        if now_ns >= self._shared_next_ns:
            self._shared_next_ns = now_ns + self.PRESSURE_SAMPLE_NS
            self._adjust_fraction(client.sample(self._demand, now_ns=now_ns))
        elif now_ns >= client.valid_until_ns or not self._demand:
            self._adjust_fraction(self.min_fraction)

    def delay_seconds(self) -> float:
        wall, cpu = monotonic_ns(), process_time_ns()
        elapsed, used = max(0, wall-self._wall_ns), max(0, cpu-self._cpu_ns)
        earned = elapsed * self.fraction
        if self._shared_client is not None:
            # An expired hint cannot earn above-floor credit during a long
            # idle interval. Charge the elapsed segments at their valid rates.
            expired = min(elapsed, max(0, wall - self._shared_client.valid_until_ns))
            earned -= expired * (self.fraction - self.min_fraction)
        self._wall_ns, self._cpu_ns = wall, cpu
        self._elapsed_ns += elapsed
        self._used_ns += used
        self._credit_ns = min(self._capacity_ns, self._credit_ns + earned - used)
        # Charge all elapsed work at the previous fraction before changing
        # the policy. The new rate applies only to future wall time.
        if self._shared_client is not None:
            self._sample_shared(wall)
        else:
            self._sample_pressure(wall)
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
            "max_fraction_of_one_core": self.max_fraction,
            "min_fraction_of_one_core": self.min_fraction,
            "pressure_state": self._pressure_state,
            "host_cpu_pressure_avg10_pct": self._pressure_pct,
            "pressure_samples": self._pressure_samples,
            "pressure_failures": self._pressure_failures,
            "budget_changes": self._budget_changes,
            "process_cpu_ns": self._used_ns,
            "elapsed_wall_ns": self._elapsed_ns,
            "pause_requests": self._pauses,
            "requested_pause_ns": self._pause_ns,
            "cpu_debt_ns": max(0, int(-self._credit_ns)),
            **({"shared_allocation": True, "shared_demand": self._demand,
                "shared_state": self._shared_client.state,
                "shared_samples": self._shared_client.samples,
                "shared_failures": self._shared_client.failures}
               if self._shared_client is not None else {}),
        }
