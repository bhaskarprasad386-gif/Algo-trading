"""Offline-only RSI/BB research; no live imports, signals or backtest runner.

Caller must supply independently verified, closed, timestamped 1m/5m bars.
No implicit resampling, guessed archive fields, or forward-looking pivots.
"""
from __future__ import annotations

from math import isfinite, sqrt


def _closed_bars(rows, timeframe):
    if timeframe not in ("1m", "5m"):
        raise ValueError("timeframe must be 1m or 5m")
    seconds = 60 if timeframe == "1m" else 300
    if not isinstance(rows, (list, tuple)):
        raise ValueError("bars must be a bounded list or tuple")
    if len(rows) > 5000:
        raise ValueError("maximum 5000 bars per request")
    result, previous, identity = [], None, None
    # These diagnostics intentionally accept a single continuous segment only.
    # Never bridge market close, holidays, outages or session boundaries.
    for row in rows:
        if not isinstance(row, dict) or row.get("closed") is not True:
            raise ValueError("only verified closed bars allowed")
        ts = row.get("start_timestamp_ns")
        if isinstance(ts, bool) or not isinstance(ts, int) or ts <= 0:
            raise ValueError("exact integer nanosecond timestamps required")
        if ts % (seconds * 1_000_000_000) != 0:
            raise ValueError("bar timestamp not aligned to timeframe")
        if previous is not None and ts - previous != seconds * 1_000_000_000:
            raise ValueError("missing or duplicate bar; no synthetic fill")
        previous = ts
        key = (row.get("underlying"), row.get("session_date"))
        if not all(key) or (identity is not None and key != identity):
            raise ValueError("mixed or missing session/underlying")
        identity = key
        try:
            o, h, l, c = (float(row[k]) for k in ("open", "high", "low", "close"))
        except (KeyError, ValueError, TypeError, OverflowError) as exc:
            raise ValueError("missing or invalid OHLC") from exc
        if not all(isfinite(v) and v > 0 for v in (o, h, l, c)) or h < max(o, c, l) or l > min(o, c):
            raise ValueError("invalid OHLC")
        result.append((ts, h, l, c))
    return result


def _rsi(closes, period=14):
    result = [None] * len(closes)
    if len(closes) <= period:
        return result
    diffs = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(d, 0) for d in diffs[:period]) / period
    loss = sum(max(-d, 0) for d in diffs[:period]) / period
    def value(g, l):
        return 50.0 if g == l == 0 else (100.0 if l == 0 else 100.0 - 100.0 / (1.0 + g / l))
    result[period] = value(gain, loss)
    for i in range(period + 1, len(closes)):
        gain = (gain * (period - 1) + max(diffs[i-1], 0)) / period
        loss = (loss * (period - 1) + max(-diffs[i-1], 0)) / period
        result[i] = value(gain, loss)
    return result


def _bb(closes, period=20, deviation=2.0):
    widths = [None] * len(closes)
    for i in range(period - 1, len(closes)):
        window = closes[i-period+1:i+1]
        mean = sum(window) / period
        sigma = sqrt(sum((v - mean)**2 for v in window) / period)
        widths[i] = 2 * deviation * sigma / mean
    return widths


def _confirmed_pivots(bars, radius):
    pivots = []
    for i in range(radius, len(bars) - radius):
        highs = [x[1] for x in bars[i-radius:i+radius+1]]
        lows = [x[2] for x in bars[i-radius:i+radius+1]]
        if bars[i][1] == max(highs) and highs.count(bars[i][1]) == 1:
            pivots.append((i, "HIGH", bars[i][1]))
        if bars[i][2] == min(lows) and lows.count(bars[i][2]) == 1:
            pivots.append((i, "LOW", bars[i][2]))
    return pivots


def analyze_rsi_bb_bars(rows, *, timeframe, pivot_radius=3, rsi_period=14,
                        bb_period=20, squeeze_lookback=20):
    """Return observed RSI divergence, RSI extremes and BB compression diagnostics.

    Squeeze uses the prior *completed* bandwidth distribution (not future data).
    Divergence requires price higher-high/lower-low AND RSI lower-high/higher-low.
    These are descriptive conditions, not entry triggers or performance claims.
    """
    if any(isinstance(x, bool) or not isinstance(x, int) or x < minimum
           for x, minimum in ((pivot_radius, 2), (rsi_period, 2),
                              (bb_period, 2), (squeeze_lookback, 3))):
        raise ValueError("invalid window")
    bars = _closed_bars(rows, timeframe)
    base = {"status": "INSUFFICIENT_DATA", "timeframe": timeframe,
            "actionable": False, "signal": None, "backtest_executed": False,
            "observations": len(bars)}
    if len(bars) < max(rsi_period + 2*pivot_radius + 2, bb_period + squeeze_lookback):
        return {**base, "reason": "WARMUP_OR_COVERAGE_INSUFFICIENT"}
    closes = [x[3] for x in bars]
    rsi, bandwidth = _rsi(closes, rsi_period), _bb(closes, bb_period)
    pairs = {}
    pivots = _confirmed_pivots(bars, pivot_radius)
    for kind in ("HIGH", "LOW"):
        candidates = [(i, price) for i, side, price in pivots
                      if side == kind and rsi[i] is not None]
        if len(candidates) < 2:
            pairs[kind] = {"status": "INSUFFICIENT_PIVOTS"}
            continue
        (a, price_a), (b, price_b) = candidates[-2:]
        divergence = (price_b > price_a and rsi[b] < rsi[a]) if kind == "HIGH" else (
            price_b < price_a and rsi[b] > rsi[a])
        pairs[kind] = {"status": "OBSERVED", "previous_index": a,
                       "previous_confirmed_at_index": a + pivot_radius,
                       "current_confirmed_at_index": b + pivot_radius,
                       "current_index": b, "previous_price": price_a,
                       "current_price": price_b, "previous_rsi": round(rsi[a], 4),
                       "current_rsi": round(rsi[b], 4),
                       "regular_divergence": divergence,
                       "previous_rsi_above_60": rsi[a] > 60,
                       "current_rsi_below_60": rsi[b] < 60,
                       "previous_above_60_current_below_60": (
                           rsi[a] > 60 and rsi[b] < 60) if kind == "HIGH" else None,
                       "both_swing_rsi_above_60": (
                           rsi[a] > 60 and rsi[b] > 60) if kind == "HIGH" else None,
                       "previous_below_40_current_above_40": (
                           rsi[a] < 40 and rsi[b] > 40) if kind == "LOW" else None,
                       "rsi_lower_high": rsi[b] < rsi[a] if kind == "HIGH" else None,
                       "rsi_higher_low": rsi[b] > rsi[a] if kind == "LOW" else None,
                       "price_higher_high": price_b > price_a if kind == "HIGH" else None,
                       "price_lower_low": price_b < price_a if kind == "LOW" else None}
    current_width = bandwidth[-1]
    history = [v for v in bandwidth[-squeeze_lookback-1:-1] if v is not None]
    squeeze = (current_width <= min(history)) if len(history) == squeeze_lookback else None
    # No signal is inferred from a squeeze alone; it can precede either direction.
    # Divergence is NOT a gate. Preserve non-divergent observations as
    # independent research categories without producing an entry decision.
    recent = closes[-min(len(closes), 8):]
    low = min(x[2] for x in bars[-min(len(bars), 8):])
    high = max(x[1] for x in bars[-min(len(bars), 8):])
    direct_rebound = (rsi[-1] > rsi[-2] and closes[-1] > closes[-2]
                      and min(x[2] for x in bars[-4:]) == low)
    direct_rejection = (rsi[-1] < rsi[-2] and closes[-1] < closes[-2]
                        and max(x[1] for x in bars[-4:]) == high)
    high_divergence = pairs["HIGH"].get("regular_divergence") is True
    low_divergence = pairs["LOW"].get("regular_divergence") is True
    independent = {
        "divergence_required": False,
        "direct_rebound_observed": direct_rebound,
        "direct_rejection_observed": direct_rejection,
        "non_divergent_rebound_observed": direct_rebound and not low_divergence,
        "non_divergent_rejection_observed": direct_rejection and not high_divergence,
        "squeeze_without_divergence": squeeze is True and not (
            high_divergence or low_divergence),
        "retest_confirmation": "NOT_EVALUATED_REQUIRES_EXPLICIT_RETEST_GEOMETRY",
        "futures_flow_confirmation": "NOT_EVALUATED_NO_FUTURES_INPUT",
        "interpretation": "DESCRIPTIVE_NOT_ENTRY_CONFIRMATION",
    }
    return {**base, "status": "OBSERVED", "reason": None,
            "rsi_current": round(rsi[-1], 4),
            "rsi_overbought_70": rsi[-1] >= 70,
            "rsi_oversold_30": rsi[-1] <= 30,
            "high_swing": pairs["HIGH"], "low_swing": pairs["LOW"],
            "non_divergence_research": independent,
            "bb_relative_bandwidth": round(current_width, 8),
            "bb_new_lookback_low": squeeze,
            "bb_expanding_from_previous": (current_width > bandwidth[-2]
                if bandwidth[-2] is not None else None),
            "interpretation": "DESCRIPTIVE_RESEARCH_ONLY"}
