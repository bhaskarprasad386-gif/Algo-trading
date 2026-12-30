"""Pure bounded market observations; no socket, disk, replay or order dependencies.

This is an opt-in foundation, not an active scanner signal source.
All timestamps are provider/source nanoseconds, not local arrival time.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from math import isfinite

MIN_WINDOW_NS = 5 * 60 * 1_000_000_000
MAX_WINDOW_NS = 60 * 60 * 1_000_000_000
MAX_CONTIGUOUS_GAP_NS = 60 * 1_000_000_000


@dataclass(frozen=True, slots=True)
class Observation:
    timestamp_ns: int
    price: float
    volume: int | None = None
    oi: int | None = None
    oi_timestamp_ns: int | None = None


@dataclass(frozen=True, slots=True)
class OIChange:
    timestamp_ns: int
    previous_timestamp_ns: int
    delta: int
    velocity_per_minute: float


@dataclass(frozen=True, slots=True)
class ObservationSnapshot:
    as_of_ns: int
    coverage_ns: int
    eligible: bool
    observations: tuple[Observation, ...]
    oi_changes: tuple[OIChange, ...]
    last_oi_timestamp_ns: int | None
    status: str


class RollingMarketObservation:
    """Single-instrument worker-owned state; not thread-safe, never blocks on I/O.

    Callers must partition by full contract identity (exchange, token, expiry).
    The first observation is a baseline, not proof of a 5-minute history.
    """

    def __init__(self, *, max_events: int = 100_000) -> None:
        if not isinstance(max_events, int) or isinstance(max_events, bool) or max_events < 2:
            raise ValueError("max_events must be at least two")
        self._rows: deque[Observation] = deque()
        self._oi_changes: deque[OIChange] = deque()
        self._max_events = max_events
        self._last_oi: tuple[int, int] | None = None
        self._last_source_ns: int | None = None
        self._gap = False

    def reset_session(self) -> None:
        """Explicit new-session/contract rollover reset by the owning worker.

        Never infer a session boundary from a quiet feed or wall-clock midnight.
        Previous-session references are maintained separately; this operation
        only clears intraday rolling observations and OI velocity baselines.
        """
        self._rows.clear()
        self._oi_changes.clear()
        self._last_oi = None
        self._last_source_ns = None
        self._gap = False

    def observe(self, row: Observation) -> bool:
        if (not isinstance(row.timestamp_ns, int) or isinstance(row.timestamp_ns, bool)
                or row.timestamp_ns <= 0 or type(row.price) not in (int, float)
                or not isfinite(row.price) or row.price <= 0
                or (row.volume is not None and (type(row.volume) is not int or row.volume < 0))
                or (row.oi is not None and (type(row.oi) is not int or row.oi < 0))
                or (row.oi_timestamp_ns is not None and
                    (type(row.oi_timestamp_ns) is not int or
                     row.oi_timestamp_ns <= 0 or row.oi_timestamp_ns > row.timestamp_ns))):
            return False
        if self._last_source_ns is not None and row.timestamp_ns <= self._last_source_ns:
            return False
        self._last_source_ns = row.timestamp_ns
        cutoff = row.timestamp_ns - MAX_WINDOW_NS
        while self._rows and self._rows[0].timestamp_ns < cutoff:
            self._rows.popleft()
        while self._oi_changes and self._oi_changes[0].timestamp_ns < cutoff:
            self._oi_changes.popleft()
        if len(self._rows) >= self._max_events:
            self._rows.popleft()
            self._gap = True
        self._rows.append(row)
        if row.oi is not None and row.oi_timestamp_ns is not None:
            previous = self._last_oi
            if previous is None:
                # Never advance a trusted baseline using a stale carried OI
                # value; a subsequent fresh observation may establish it.
                if row.timestamp_ns - row.oi_timestamp_ns <= 60_000_000_000:
                    self._last_oi = (row.oi_timestamp_ns, row.oi)
            elif row.oi_timestamp_ns > previous[0]:
                # A carried stale OI sample cannot move the trusted baseline.
                # An old baseline (>60s) cannot produce a trustworthy velocity:
                # rebaseline on the next fresh provider update instead.
                if row.timestamp_ns - row.oi_timestamp_ns <= 60_000_000_000:
                    elapsed = row.oi_timestamp_ns - previous[0]
                    if row.oi != previous[1] and elapsed <= 60_000_000_000:
                        # Bound only when adding a real OI change; repeated
                        # quotes must not evict OI evidence or poison quality.
                        if len(self._oi_changes) >= self._max_events:
                            self._oi_changes.popleft()
                            self._gap = True
                        self._oi_changes.append(OIChange(
                            row.oi_timestamp_ns, previous[0], row.oi - previous[1],
                            (row.oi - previous[1]) * 60_000_000_000 / elapsed))
                    self._last_oi = (row.oi_timestamp_ns, row.oi)
            elif row.oi_timestamp_ns == previous[0] and row.oi != previous[1]:
                # Same timestamp with conflicting values: never infer velocity.
                self._gap = True
        return True

    def snapshot(self, now_ns: int) -> ObservationSnapshot:
        if type(now_ns) is not int or now_ns <= 0:
            raise ValueError("now_ns must be positive integer nanoseconds")
        cutoff = now_ns - MAX_WINDOW_NS
        rows = tuple(x for x in self._rows if cutoff <= x.timestamp_ns <= now_ns)
        changes = tuple(x for x in self._oi_changes if cutoff <= x.timestamp_ns <= now_ns)
        coverage = rows[-1].timestamp_ns - rows[0].timestamp_ns if rows else 0
        fresh = bool(rows) and now_ns - rows[-1].timestamp_ns <= 60_000_000_000
        # Check the newest contiguous observation run, not just first/last
        # timestamps. A long missing interval cannot masquerade as 5m of
        # continuous data, even when the retained window spans 60m.
        contiguous_start = rows[-1].timestamp_ns if rows else 0
        for i in range(len(rows) - 1, 0, -1):
            if rows[i].timestamp_ns - rows[i - 1].timestamp_ns > MAX_CONTIGUOUS_GAP_NS:
                break
            contiguous_start = rows[i - 1].timestamp_ns
        contiguous_coverage = rows[-1].timestamp_ns - contiguous_start if rows else 0
        eligible = contiguous_coverage >= MIN_WINDOW_NS and fresh and not self._gap
        status = ("OBSERVATION_GAP" if self._gap else
                  "STALE" if rows and not fresh else
                  "READY" if eligible else
                  "OBSERVATION_DISCONTINUITY" if coverage >= MIN_WINDOW_NS and fresh else "WARMING")
        return ObservationSnapshot(now_ns, coverage, eligible, rows, changes,
                                   (self._last_oi[0] if self._last_oi and
                                    0 <= now_ns - self._last_oi[0] <= 60_000_000_000
                                    else None), status)
