"""Causal, bounded directional context. Quote imbalance is a proxy, not trade aggression."""
from __future__ import annotations

from dataclasses import dataclass
from math import sqrt
from statistics import fmean

from .market_intelligence_observation import (
    MAX_CONTIGUOUS_GAP_NS, ObservationSnapshot,
)
from .market_intelligence_candles import CandleProjection, MINUTE_NS

WINDOWS = (5, 15, 30, 60)


@dataclass(frozen=True, slots=True)
class WindowPressure:
    minutes: int
    coverage_ns: int
    status: str
    price_change: float | None
    volume_delta: int | None
    observed_vwap_proxy: float | None
    oi_delta: int | None
    quote_imbalance: float | None
    mean_relative_spread: float | None
    quote_samples: int


@dataclass(frozen=True, slots=True)
class ClosedCandleIndicators:
    interval_minutes: int
    candle_count: int
    rsi14: float | None
    bb20_lower: float | None
    bb20_mid: float | None
    bb20_upper: float | None


def window_pressure(snapshot: ObservationSnapshot, minutes: int) -> WindowPressure:
    if minutes not in WINDOWS:
        raise ValueError("unsupported pressure window")
    cutoff = snapshot.as_of_ns - minutes * MINUTE_NS
    rows = tuple(row for row in snapshot.observations
                 if cutoff <= row.timestamp_ns <= snapshot.as_of_ns)
    # Only the latest contiguous suffix is usable after a source gap.
    start = len(rows) - 1
    while start > 0 and 0 < rows[start].timestamp_ns - rows[start - 1].timestamp_ns <= MAX_CONTIGUOUS_GAP_NS:
        start -= 1
    rows = rows[max(0, start):]
    coverage = rows[-1].timestamp_ns - rows[0].timestamp_ns if rows else 0
    if (not snapshot.eligible or not rows
            or snapshot.as_of_ns - rows[-1].timestamp_ns > MAX_CONTIGUOUS_GAP_NS
            or coverage < 5 * MINUTE_NS - MAX_CONTIGUOUS_GAP_NS):
        return WindowPressure(minutes, coverage, "UNAVAILABLE", None, None,
                              None, None, None, None, 0)
    # Even when a full 15/30/60m horizon has not accumulated, return a
    # clearly labelled partial window, never describe it as complete.
    status = "FULL" if coverage >= minutes * MINUTE_NS else "PARTIAL"
    volume = None
    vwap = None
    if all(row.volume is not None for row in rows):
        deltas = tuple(b.volume - a.volume for a, b in zip(rows, rows[1:]))
        if all(delta >= 0 for delta in deltas):
            volume = sum(deltas)
            # Cumulative volume is not trade-by-trade volume at the last
            # price; label the last-price weighted estimate explicitly.
            if volume:
                vwap = sum(delta * row.price for delta, row in zip(deltas, rows[1:])) / volume
    # OI updates must be bounded by actual observation and source times.
    changes = tuple(change for change in snapshot.oi_changes
                    if rows[0].timestamp_ns <= change.previous_timestamp_ns
                    < change.timestamp_ns <= rows[-1].timestamp_ns
                    and (change.observed_at_ns is None or change.observed_at_ns <= snapshot.as_of_ns))
    imbalances = []
    spreads = []
    for row in rows:
        if (row.bid is not None and row.ask is not None and 0 < row.bid <= row.ask
                and row.bid_qty is not None and row.ask_qty is not None
                and row.bid_qty + row.ask_qty > 0):
            imbalances.append((row.bid_qty - row.ask_qty) / (row.bid_qty + row.ask_qty))
            spreads.append((row.ask - row.bid) / ((row.ask + row.bid) / 2))
    return WindowPressure(minutes, coverage, status, rows[-1].price - rows[0].price,
                          volume, vwap, sum(change.delta for change in changes) if changes else None,
                          fmean(imbalances) if imbalances else None,
                          fmean(spreads) if spreads else None, len(imbalances))


def closed_indicators(projection: CandleProjection) -> ClosedCandleIndicators:
    """Simple-window RSI and population Bollinger bands; no developing candles."""
    suffix = []
    for candle in reversed(projection.completed):
        if (not candle.complete or candle.quality != "CONTINUOUS"
                or candle.end_ns > projection.as_of_ns
                or (suffix and candle.end_ns != suffix[-1].start_ns)):
            break
        suffix.append(candle)
    closes = [candle.close for candle in reversed(suffix)]
    rsi = None
    if len(closes) >= 15:
        changes = [b - a for a, b in zip(closes[-15:], closes[-14:])]
        gains, losses = sum(max(0.0, x) for x in changes), sum(max(0.0, -x) for x in changes)
        rsi = 50.0 if gains == losses == 0 else 100.0 if losses == 0 else 100 - 100 / (1 + gains / losses)
    lower = middle = upper = None
    if len(closes) >= 20:
        middle = fmean(closes[-20:])
        deviation = sqrt(fmean((x - middle) ** 2 for x in closes[-20:]))
        lower, upper = middle - 2 * deviation, middle + 2 * deviation
    return ClosedCandleIndicators(projection.interval_minutes, len(closes), rsi, lower, middle, upper)
