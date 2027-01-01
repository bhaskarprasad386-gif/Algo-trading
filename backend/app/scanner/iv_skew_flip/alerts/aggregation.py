"""Source-event option history and completed-minute spot bars for IV alerts.

Every distinct exchange quote/OI event is retained with its source timestamps.
Spot is separately aggregated into completed one-minute OHLC bars.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right, insort_right
from collections import defaultdict
from dataclasses import dataclass, replace
from math import isfinite
from typing import Any, Callable, Iterable

from .data_adapter import contract_identity, option_observation
from .models import OptionObservation, SpotBar
from ..nse_fno_session import same_ist_session
from ..iv_provenance import valid_native_iv

NS_PER_MINUTE = 60_000_000_000


@dataclass
class _SpotBucket:
    start_ns: int
    open: float
    high: float
    low: float
    close: float
    first_source_ns: int
    last_source_ns: int


class SourceMinuteAggregator:
    def __init__(self, *, retention_minutes: int = 390) -> None:
        if retention_minutes < 15:
            raise ValueError("retention_minutes must be at least 15")
        self.retention_ns = retention_minutes * NS_PER_MINUTE
        self._options: dict[str, dict[tuple[int, int], OptionObservation]] = defaultdict(dict)
        self._option_keys: dict[str, list[tuple[int, int]]] = defaultdict(list)
        self._oi_rows: dict[str, dict[int, list[tuple[int, int]]]] = defaultdict(dict)
        self._oi_keys: dict[str, list[int]] = defaultdict(list)
        # A native capture has an independent clock; quote/OI revisions must
        # never erase its prior distinct measurement.
        self._iv_rows: dict[str, dict[int, OptionObservation]] = defaultdict(dict)
        self._iv_keys: dict[str, list[int]] = defaultdict(list)
        self._iv_conflicts: set[tuple[str, int]] = set()
        self._oi_conflicts: set[tuple[str, int]] = set()
        self._spots: dict[int, _SpotBucket] = {}
        self._spot_events: dict[int, float] = {}
        self._spot_keys: list[int] = []
        self.spot_timestamp_conflicts = 0
        self._last_spot_source_ns = 0
        self._completed_bars_minute: int | None = None
        self._completed_bars: tuple[SpotBar, ...] = ()

    @staticmethod
    def _minute(timestamp_ns: int) -> int:
        return timestamp_ns // NS_PER_MINUTE * NS_PER_MINUTE

    def ingest(self, samples: tuple[Any, ...] | list[Any], spot: Any, *, now_ns: int) -> None:
        self.ingest_observations((option_observation(sample) for sample in samples),
                                 spot, now_ns=now_ns)

    def ingest_observations(self, rows: Iterable[OptionObservation], spot: Any, *, now_ns: int) -> None:
        """Reuse already normalized immutable rows within one evaluation."""
        cutoff = now_ns - self.retention_ns
        for row in rows:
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
            # Index actual quote keys for each distinct OI capture. A
            # replacement or expiry removes its former membership, so a
            # corrected quote cannot leave phantom OI in the sparse tail.
            oi_stamp = row.oi_timestamp_ns
            previous = rows.get(event_key)
            old_valid = previous is not None and previous.oi is not None
            new_valid = (row.oi is not None and type(oi_stamp) is int
                         and 0 < oi_stamp and cutoff <= oi_stamp <= now_ns)
            if old_valid and not new_valid:
                self._remove_oi_key(row.token, event_key)
            if new_valid:
                captures = self._oi_rows[row.token]
                group = captures.get(oi_stamp)
                if group is None:
                    insort_right(self._oi_keys[row.token], oi_stamp)
                    captures[oi_stamp] = [event_key]
                else:
                    first = rows.get(group[0])
                    if (first is not None and contract_identity(first) == contract_identity(row)
                            and first.oi != row.oi):
                        self._oi_conflicts.add((row.token, oi_stamp))
                    idx = bisect_left(group, event_key)
                    if idx == len(group) or group[idx] != event_key:
                        group.insert(idx, event_key)
            rows[event_key] = row
            capture = row.iv_timestamp_ns
            if (row.iv_input == "BROKER_NATIVE" and row.iv_source == "ANGEL_ONE"
                    and row.iv is not None and type(capture) is int and cutoff <= capture <= now_ns and capture > 0):
                captures = self._iv_rows[row.token]
                if capture not in captures:
                    insort_right(self._iv_keys[row.token], capture)
                    captures[capture] = row
                elif (contract_identity(captures[capture]) == contract_identity(row)
                      and captures[capture].iv != row.iv):
                    self._iv_conflicts.add((row.token, capture))

        self._ingest_spot(spot, now_ns=now_ns)
        self._prune(cutoff)

    def _ingest_spot(self, spot: Any, *, now_ns: int) -> None:
        if spot is None:
            return
        stamp = int(getattr(spot, "timestamp_ns", 0) or 0)
        price = float(getattr(spot, "price", 0) or 0)
        if not (0 < stamp <= now_ns and stamp >= now_ns - self.retention_ns and isfinite(price) and price > 0):
            return
        # The decision journal has one canonical price per source timestamp.
        # Do not allow an ambiguous same-time revision to change only OHLC.
        # The upstream raw recorder retains its own full event identities.
        if stamp in self._spot_events:
            if self._spot_events[stamp] != price:
                self.spot_timestamp_conflicts += 1
            return
        insort_right(self._spot_keys, stamp)
        self._spot_events[stamp] = price
        minute = self._minute(stamp)
        current = self._spots.get(minute)
        if current is None:
            self._spots[minute] = _SpotBucket(minute, price, price, price, price, stamp, stamp)
        else:
            current.high = max(current.high, price)
            current.low = min(current.low, price)
            if stamp < current.first_source_ns:
                current.open, current.first_source_ns = price, stamp
            if stamp > current.last_source_ns:
                current.close, current.last_source_ns = price, stamp
        if self._completed_bars_minute is not None and minute < self._completed_bars_minute:
            self._completed_bars_minute = None
        self._last_spot_source_ns = max(self._last_spot_source_ns, stamp)

    def conflicts_with_spot(self, stamp: int, price: float) -> bool:
        return stamp in self._spot_events and self._spot_events[stamp] != price

    def previous_iv_capture(self, live: OptionObservation, *, now_ns: int) -> OptionObservation | None:
        """Latest distinct native capture prior to this capture, same contract."""
        stamp = live.iv_timestamp_ns
        if type(stamp) is not int:
            return None
        keys = self._iv_keys.get(live.token, ())
        for idx in range(bisect_left(keys, min(stamp, now_ns + 1)) - 1, -1, -1):
            row = self._iv_rows[live.token][keys[idx]]
            if contract_identity(row) == contract_identity(live):
                return row
        return None

    def native_iv_tail(self, live: OptionObservation, *, now_ns: int,
                       session_start_ns: int, limit: int = 32) -> tuple[OptionObservation, ...]:
        """Bounded causal current-session captures for observation-only research."""
        stamp = live.iv_timestamp_ns
        start_ns = max(session_start_ns, now_ns - 5 * NS_PER_MINUTE)
        if (limit <= 0 or live.iv_input != "BROKER_NATIVE"
                or not valid_native_iv(live.iv, live.iv_source, stamp,
                                       min(now_ns, live.sampled_at_ns))
                or stamp < start_ns):
            return ()
        keys = self._iv_keys.get(live.token, ())
        end = bisect_right(keys, stamp)
        if end == 0 or keys[end - 1] != stamp:
            return ()
        start = max(bisect_left(keys, start_ns), end - min(limit, 32))
        captures = self._iv_rows[live.token]
        identity = contract_identity(live)
        result = []
        for capture in keys[start:end]:
            row = captures[capture]
            if (contract_identity(row) != identity
                    or (live.token, capture) in self._iv_conflicts
                    or row.iv_input != "BROKER_NATIVE"
                    or row.source_timestamp_ns < session_start_ns
                    or row.sampled_at_ns > now_ns
                    or not valid_native_iv(row.iv, row.iv_source, capture,
                                           row.sampled_at_ns)):
                return ()
            result.append(row)
        if not result or result[-1].iv != live.iv:
            return ()
        return tuple(result)

    def wall_capture_conflict(self, rows: tuple[OptionObservation, ...], *,
                              prior_iv: OptionObservation | None) -> bool:
        return any((row.token, row.oi_timestamp_ns) in self._oi_conflicts
                   or (row.token, row.iv_timestamp_ns) in self._iv_conflicts
                   for row in rows) or (prior_iv is not None and
                       (prior_iv.token, prior_iv.iv_timestamp_ns) in self._iv_conflicts)

    def _remove_oi_key(self, token: str, event_key: tuple[int, int]) -> None:
        captures = self._oi_rows.get(token)
        if not captures:
            return
        stamp = event_key[1]
        group = captures.get(stamp)
        if not group:
            return
        idx = bisect_left(group, event_key)
        if idx == len(group) or group[idx] != event_key:
            return
        group.pop(idx)
        if not group:
            del captures[stamp]
            keys = self._oi_keys[token]
            keys.pop(bisect_left(keys, stamp))
            if not keys:
                del self._oi_keys[token]
                del self._oi_rows[token]

    def _prune(self, cutoff: int) -> None:
        # Source keys are sorted even for delayed ticks. Remove only the
        # expired prefix instead of rebuilding every contract's history each second.
        for token, keys in tuple(self._option_keys.items()):
            expired = bisect_left(keys, (cutoff, float("-inf")))
            if expired:
                rows = self._options[token]
                for key in keys[:expired]:
                    self._remove_oi_key(token, key)
                    del rows[key]
                del keys[:expired]
            if not keys:
                del self._option_keys[token]
                del self._options[token]
        for token, keys in tuple(self._oi_keys.items()):
            expired = bisect_left(keys, cutoff)
            for stamp in keys[:expired]:
                del self._oi_rows[token][stamp]
            del keys[:expired]
            if not keys:
                del self._oi_keys[token]
                del self._oi_rows[token]
        for token, keys in tuple(self._iv_keys.items()):
            expired = bisect_left(keys, cutoff)
            for stamp in keys[:expired]:
                del self._iv_rows[token][stamp]
            del keys[:expired]
            if not keys:
                del self._iv_keys[token]
                del self._iv_rows[token]
        if self._iv_conflicts:
            self._iv_conflicts = {key for key in self._iv_conflicts if key[1] >= cutoff}
        if self._oi_conflicts:
            self._oi_conflicts = {key for key in self._oi_conflicts if key[1] >= cutoff}
        expired = bisect_left(self._spot_keys, cutoff)
        for stamp in self._spot_keys[:expired]:
            del self._spot_events[stamp]
        del self._spot_keys[:expired]
        # Late buckets may arrive out of insertion order.
        expired_spots = [stamp for stamp in self._spots if stamp + NS_PER_MINUTE <= cutoff]
        if expired_spots:
            for stamp in expired_spots:
                del self._spots[stamp]
            self._completed_bars_minute = None

    def restore_sampler_history(
        self, sampler: Any, tokens: tuple[str, ...], *, now_ns: int,
        expected_identities: dict[str, tuple] | None = None, restore_spot: bool = True,
    ) -> int:
        """Rehydrate new active contract identities and optionally durable spot bars."""
        history_snapshot = getattr(sampler, "history_snapshot", None)
        rows: list[Any] = []
        if callable(history_snapshot):
            for token in tokens:
                for row in history_snapshot(str(token)):
                    if expected_identities is None or contract_identity(row) == expected_identities.get(token):
                        rows.append(row)
        # Restore the dedicated spot journal as independently timestamped
        # evidence. Never attach a later spot price to an older quote.
        spot_events: dict[int, float] = {}
        spot_history = getattr(sampler, "spot_history_snapshot", None)
        if restore_spot and callable(spot_history):
            for stamp, price in spot_history(now_ns=now_ns):
                stamp, price = int(stamp), float(price)
                if now_ns - self.retention_ns <= stamp <= now_ns and stamp > 0 and price > 0:
                    spot_events.setdefault(stamp, price)
        # Raw samples retain their original independent source clocks; when
        # no dedicated journal exists, their spot fields are spot observations,
        # not proof that the quote occurred at that spot price.
        if restore_spot and not spot_events:
            for row in rows:
                stamp = int(getattr(row, "spot_timestamp_ns", 0) or 0)
                price = float(getattr(row, "spot_price", 0) or 0)
                if now_ns - self.retention_ns <= stamp <= now_ns and stamp > 0 and price > 0:
                    spot_events.setdefault(stamp, price)
        for stamp, price in sorted(spot_events.items()):
            spot = type("SpotEvent", (), {"timestamp_ns": stamp, "price": price})()
            self._ingest_spot(spot, now_ns=now_ns)
        normalized = []
        for sample in rows:
            row = option_observation(sample)
            if (row.spot_timestamp_ns > row.source_timestamp_ns
                    or not same_ist_session(row.spot_timestamp_ns, row.source_timestamp_ns)):
                pos = bisect_right(self._spot_keys, row.source_timestamp_ns) - 1
                stamp = self._spot_keys[pos] if pos >= 0 else 0
                if stamp and same_ist_session(stamp, row.source_timestamp_ns):
                    row = replace(row, spot_timestamp_ns=stamp, spot_price=self._spot_events[stamp])
                else:
                    # Retain quote/IV/OI evidence but explicitly withhold a
                    # nonexistent causal spot context. Raw history stays intact.
                    row = replace(row, spot_timestamp_ns=0, spot_price=0.0)
            normalized.append(row)
        if normalized:
            self.ingest_observations(normalized, None, now_ns=now_ns)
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
        oi_only: bool = False,
        distinct_quotes: bool = False,
        oi_before_ns: int | None = None,
    ) -> tuple[OptionObservation, ...]:
        """Read only the latest required prior events, retaining full history for replay."""
        if limit <= 0:
            return ()
        if oi_only and distinct_quotes:
            raise ValueError("select either OI captures or distinct quotes")
        if oi_only:
            keys = self._oi_keys.get(str(token), ())
            captures = self._oi_rows.get(str(token), {})
            rows = self._options.get(str(token), {})
            result = []
            end = bisect_right(keys, now_ns)
            if oi_before_ns is not None:
                end = min(end, bisect_left(keys, oi_before_ns))
            for idx in range(end - 1, -1, -1):
                for key in captures[keys[idx]]:
                    if key >= before or key[0] > now_ns:
                        break
                    row = rows[key]
                    if predicate is None or predicate(row):
                        result.append(row)
                        break
                if len(result) == limit:
                    break
            return tuple(reversed(result))
        keys = self._option_keys.get(str(token), ())
        rows = self._options.get(str(token), {})
        end = min(bisect_left(keys, before), bisect_right(keys, (now_ns, float("inf"))))
        result = []
        seen_quotes = set()
        # For momentum, skip every revision of the current quote, then
        # select the latest valid event for each distinct exchange quote.
        if distinct_quotes:
            end = min(end, bisect_left(keys, (before[0], float("-inf"))))
        for idx in range(end - 1, -1, -1):
            row = rows[keys[idx]]
            if distinct_quotes and row.source_timestamp_ns in seen_quotes:
                continue
            if predicate is None or predicate(row):
                result.append(row)
                if distinct_quotes:
                    seen_quotes.add(row.source_timestamp_ns)
                if len(result) == limit:
                    break
        return tuple(reversed(result))

    def spot_bars(self, *, now_ns: int) -> tuple[SpotBar, ...]:
        current_minute = self._minute(now_ns)
        if self._completed_bars_minute != current_minute:
            self._completed_bars = tuple(
                SpotBar(row.start_ns, row.open, row.high, row.low, row.close)
                for stamp, row in sorted(self._spots.items())
                if stamp < current_minute
            )
            self._completed_bars_minute = current_minute
        return self._completed_bars

    def option_tokens(self) -> tuple[str, ...]:
        return tuple(self._options)

