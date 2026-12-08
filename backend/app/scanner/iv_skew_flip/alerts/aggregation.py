"""Source-event option history and completed-minute spot bars for IV alerts.

Every distinct exchange quote/OI event is retained with its source timestamps.
Spot is separately aggregated into completed one-minute OHLC bars.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right, insort_right
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Callable

from .data_adapter import option_observation
from .models import OptionObservation, SpotBar

NS_PER_MINUTE = 60_000_000_000


@dataclass
class _SpotBucket:
    start_ns: int
    open: float
    high: float
    low: float
    close: float
    last_source_ns: int


class SourceMinuteAggregator:
    def __init__(self, *, retention_minutes: int = 390) -> None:
        if retention_minutes < 15:
            raise ValueError("retention_minutes must be at least 15")
        self.retention_ns = retention_minutes * NS_PER_MINUTE
        self._options: dict[str, dict[tuple[int, int], OptionObservation]] = defaultdict(dict)
        self._option_keys: dict[str, list[tuple[int, int]]] = defaultdict(list)
        self._spots: dict[int, _SpotBucket] = {}
        self._last_spot_source_ns = 0

    @staticmethod
    def _minute(timestamp_ns: int) -> int:
        return timestamp_ns // NS_PER_MINUTE * NS_PER_MINUTE

    def ingest(self, samples: tuple[Any, ...] | list[Any], spot: Any, *, now_ns: int) -> None:
        cutoff = now_ns - self.retention_ns
        for sample in samples:
            row = option_observation(sample)
            if row.source_timestamp_ns <= 0 or row.source_timestamp_ns > now_ns:
                continue
            if row.source_timestamp_ns < cutoff:
                continue
            # Preserve every distinct exchange observation, not one sample per
            # minute. This captures asynchronous IV/OI/volume changes at their
            # own source timestamps without imposing a sampling cadence.
            event_key = (row.source_timestamp_ns, int(row.oi_timestamp_ns or 0))
            rows = self._options[row.token]
            if event_key not in rows:
                keys = self._option_keys[row.token]
                if not keys or event_key > keys[-1]:
                    keys.append(event_key)
                else:
                    insort_right(keys, event_key)
            rows[event_key] = row

        self._ingest_spot(spot, now_ns=now_ns)
        self._prune(cutoff)

    def _ingest_spot(self, spot: Any, *, now_ns: int) -> None:
        if spot is not None:
            stamp = int(getattr(spot, "timestamp_ns", 0) or 0)
            price = float(getattr(spot, "price", 0) or 0)
            if 0 < stamp <= now_ns and stamp > self._last_spot_source_ns and price > 0:
                minute = self._minute(stamp)
                current = self._spots.get(minute)
                if current is None:
                    self._spots[minute] = _SpotBucket(minute, price, price, price, price, stamp)
                else:
                    current.high = max(current.high, price)
                    current.low = min(current.low, price)
                    current.close = price
                    current.last_source_ns = stamp
                self._last_spot_source_ns = stamp

    def _prune(self, cutoff: int) -> None:
        # Source keys are sorted even for delayed ticks. Remove only the
        # expired prefix instead of rebuilding every contract's history each second.
        for token, keys in tuple(self._option_keys.items()):
            expired = bisect_left(keys, (cutoff, float("-inf")))
            if expired:
                rows = self._options[token]
                for key in keys[:expired]:
                    del rows[key]
                del keys[:expired]
            if not keys:
                del self._option_keys[token]
                del self._options[token]
        self._spots = {stamp: row for stamp, row in self._spots.items() if stamp >= cutoff}

    def restore_sampler_history(self, sampler: Any, tokens: tuple[str, ...], *, now_ns: int) -> int:
        """Rehydrate retained option events and completed spot bars from sampler history."""
        history_snapshot = getattr(sampler, "history_snapshot", None)
        if not callable(history_snapshot):
            return 0
        rows: list[Any] = []
        for token in tokens:
            rows.extend(history_snapshot(str(token)))
        if not rows:
            return 0
        self.ingest(rows, None, now_ns=now_ns)
        # Prefer the dedicated durable spot-tick journal. Paired option-row
        # spot values are only a compatibility fallback and may be sparse.
        spot_events: dict[int, float] = {}
        spot_history = getattr(sampler, "spot_history_snapshot", None)
        if callable(spot_history):
            for stamp, price in spot_history(now_ns=now_ns):
                stamp = int(stamp)
                price = float(price)
                if 0 < stamp <= now_ns and price > 0:
                    spot_events.setdefault(stamp, price)
        if not spot_events:
            for row in rows:
                stamp = int(getattr(row, "spot_timestamp_ns", 0) or 0)
                price = float(getattr(row, "spot_price", 0) or 0)
                if 0 < stamp <= now_ns and price > 0:
                    spot_events.setdefault(stamp, price)
        for stamp, price in sorted(spot_events.items()):
            spot = type("SpotEvent", (), {"timestamp_ns": stamp, "price": price})()
            self._ingest_spot(spot, now_ns=now_ns)
        self._prune(now_ns - self.retention_ns)
        return len(rows)

    def option_history(self, token: str, *, now_ns: int) -> tuple[OptionObservation, ...]:
        """Return every ordered source observation in the retained session.

        The orchestrator removes the current live event by its source-event key;
        this layer never discards an observation based on age or minute boundary.
        """
        rows = self._options.get(str(token), {})
        return tuple(rows[key] for key in self._option_keys.get(str(token), ()) if key[0] <= now_ns)

    def option_tail(
        self, token: str, *, before: tuple[int, int], now_ns: int, limit: int,
        predicate: Callable[[OptionObservation], bool] | None = None,
    ) -> tuple[OptionObservation, ...]:
        """Read only the latest required prior events, retaining full history for replay."""
        if limit <= 0:
            return ()
        keys = self._option_keys.get(str(token), ())
        rows = self._options.get(str(token), {})
        end = min(bisect_left(keys, before), bisect_right(keys, (now_ns, float("inf"))))
        result = []
        for idx in range(end - 1, -1, -1):
            row = rows[keys[idx]]
            if predicate is None or predicate(row):
                result.append(row)
                if len(result) == limit:
                    break
        return tuple(reversed(result))

    def spot_bars(self, *, now_ns: int) -> tuple[SpotBar, ...]:
        current_minute = self._minute(now_ns)
        return tuple(
            SpotBar(row.start_ns, row.open, row.high, row.low, row.close)
            for stamp, row in sorted(self._spots.items())
            if stamp < current_minute
        )

    def option_tokens(self) -> tuple[str, ...]:
        return tuple(self._options)
