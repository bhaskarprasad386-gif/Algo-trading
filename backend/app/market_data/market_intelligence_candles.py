"""Pure 1m/5m candle projection from bounded source observations.

Only completed candles are indicator-ready; an incomplete candle is explicitly
separate. Cumulative day volume is differenced only across ordered samples.
This module has no live scanner, broker, recorder or filesystem dependencies.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .market_intelligence_observation import (
    MAX_WINDOW_NS, MIN_WINDOW_NS, Observation,
)

MINUTE_NS = 60_000_000_000
SUPPORTED_CANDLE_MINUTES = (1, 5)


@dataclass(frozen=True, slots=True)
class Candle:
    start_ns: int
    end_ns: int
    open: float
    high: float
    low: float
    close: float
    traded_volume: int | None
    sample_count: int
    complete: bool
    quality: str = "UNVERIFIED"


@dataclass(frozen=True, slots=True)
class CandleProjection:
    as_of_ns: int
    interval_minutes: int
    completed: tuple[Candle, ...]
    developing: Candle | None
    coverage_ns: int
    eligible_5m: bool
    volume_quality: str


def project_candles(observations: Iterable[Observation], *,
                    now_ns: int, interval_minutes: int) -> CandleProjection:
    if type(now_ns) is not int or now_ns <= 0:
        raise ValueError("now_ns must be positive integer nanoseconds")
    if type(interval_minutes) is not int or interval_minutes not in SUPPORTED_CANDLE_MINUTES:
        raise ValueError("only 1m and 5m candles are supported")
    period = interval_minutes * MINUTE_NS
    cutoff = now_ns - MAX_WINDOW_NS
    rows = []
    last_ns = None
    for row in observations:
        if not isinstance(row, Observation):
            raise TypeError("observations must contain Observation records")
        if last_ns is not None and row.timestamp_ns <= last_ns:
            raise ValueError("source observations must be strictly time ordered")
        last_ns = row.timestamp_ns
        if cutoff <= row.timestamp_ns <= now_ns:
            rows.append(row)
    if not rows:
        return CandleProjection(now_ns, interval_minutes, (), None, 0, False,
                                "NO_VOLUME_SAMPLES")
    buckets: dict[int, list[Observation]] = {}
    for row in rows:
        start = row.timestamp_ns // period * period
        buckets.setdefault(start, []).append(row)
    complete = []
    developing = None
    quality = "CUMULATIVE_VOLUME_DELTA"
    previous_volume = None
    # Only consecutive day-volume counters can establish traded volume.
    volume_by_bucket: dict[int, int] = {}
    invalid_volume_buckets: set[int] = set()
    for row in rows:
        key = row.timestamp_ns // period * period
        if row.volume is None:
            invalid_volume_buckets.add(key)
            previous_volume = None
        elif previous_volume is None:
            invalid_volume_buckets.add(key)
            previous_volume = row.volume
        elif row.volume < previous_volume:
            invalid_volume_buckets.add(key)
            previous_volume = row.volume
        else:
            volume_by_bucket[key] = volume_by_bucket.get(key, 0) + row.volume - previous_volume
            previous_volume = row.volume
    for start, group in sorted(buckets.items()):
        end = start + period
        is_complete = end <= now_ns
        volume = None if start in invalid_volume_buckets else volume_by_bucket.get(start)
        if volume is None:
            quality = "PARTIAL_OR_UNAVAILABLE"
        # A closed bucket is not proof of continuous market observations.
        maximum_gap_ns = MINUTE_NS if interval_minutes == 5 else MINUTE_NS // 2
        max_gap = max((right.timestamp_ns - left.timestamp_ns
                       for left, right in zip(group, group[1:])), default=period)
        observed_span = group[-1].timestamp_ns - group[0].timestamp_ns
        quality_flag = ("CONTINUOUS" if len(group) >= 2
                        and max_gap <= maximum_gap_ns
                        and observed_span >= period // 2
                        and group[0].timestamp_ns - start <= maximum_gap_ns
                        and end - group[-1].timestamp_ns <= maximum_gap_ns
                        else "SPARSE")
        candle = Candle(start, end, group[0].price,
                        max(r.price for r in group), min(r.price for r in group),
                        group[-1].price, volume, len(group), is_complete, quality_flag)
        if is_complete:
            complete.append(candle)
        else:
            developing = candle
    coverage = rows[-1].timestamp_ns - rows[0].timestamp_ns
    fresh = now_ns - rows[-1].timestamp_ns <= MINUTE_NS
    return CandleProjection(now_ns, interval_minutes, tuple(complete), developing,
                            coverage, coverage >= MIN_WINDOW_NS and fresh,
                            quality)

