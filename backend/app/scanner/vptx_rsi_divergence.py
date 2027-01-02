"""Causal RSI divergence evidence for VPT-X shadow classification.

Uses only completed, contiguous exchange-time candles. Confirmed pivots require
right-hand observations already seen; developing pivots never enter confirmed
signals. No broker access, I/O, order routing, or alert-side effects.
"""
from math import isfinite

PERIOD = 14


def rsi_series(bars, period=PERIOD):
    """Wilder RSI aligned to input bars, with None until period changes exist."""
    if not isinstance(period, int) or isinstance(period, bool) or period < 2:
        raise ValueError("invalid RSI period")
    out = [None] * len(bars)
    if len(bars) <= period:
        return out
    closes = [float(b["close"]) for b in bars]
    if not all(isfinite(p) and p > 0 for p in closes):
        raise ValueError("invalid close")
    changes = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    gain = sum(max(c, 0) for c in changes[:period]) / period
    loss = sum(max(-c, 0) for c in changes[:period]) / period
    def value(g, l):
        return 50.0 if g == l == 0 else 100.0 if l == 0 else 100 - 100 / (1 + g / l)
    out[period] = value(gain, loss)
    for i in range(period + 1, len(bars)):
        change = changes[i - 1]
        gain = (gain * (period - 1) + max(change, 0)) / period
        loss = (loss * (period - 1) + max(-change, 0)) / period
        out[i] = value(gain, loss)
    return out


def _pivots(bars, side, radius):
    field = "low" if side == "LOW" else "high"
    points = []
    for i in range(radius, len(bars) - radius):
        value = bars[i][field]
        left = [bars[j][field] for j in range(i - radius, i)]
        right = [bars[j][field] for j in range(i + 1, i + radius + 1)]
        # Strict pivots prevent duplicate plateaus from creating fake divergence.
        if (all(value < x for x in left + right) if side == "LOW"
                else all(value > x for x in left + right)):
            points.append(i)
    return points


def detect_divergence(bars, *, timeframe="1m", radius=2, min_rsi_delta=2.0):
    """Latest confirmed regular/hidden divergence for both directions.

    Pivot RSI is sampled at the same price-pivot candle; no future RSI values.
    A signal is evidence, never a standalone entry trigger.
    """
    if timeframe not in ("1m", "5m") or radius < 1:
        raise ValueError("invalid divergence settings")
    step = 60_000 if timeframe == "1m" else 300_000
    if any(b["start_ms"] + step != bars[i + 1]["start_ms"]
           for i, b in enumerate(bars[:-1])):
        return {"status": "GAPPED_HISTORY", "signals": []}
    if len(bars) < PERIOD + 2 * radius + 2:
        return {"status": "INSUFFICIENT_HISTORY", "signals": []}
    rsi = rsi_series(bars)
    signals = []
    for side in ("LOW", "HIGH"):
        pivots = [i for i in _pivots(bars, side, radius) if rsi[i] is not None]
        if len(pivots) < 2:
            continue
        first, second = pivots[-2:]
        a, b = bars[first], bars[second]
        ra, rb = rsi[first], rsi[second]
        if side == "LOW":
            regular = b["low"] < a["low"] and rb >= ra + min_rsi_delta
            hidden = b["low"] > a["low"] and rb <= ra - min_rsi_delta
            direction = "BUY"
        else:
            regular = b["high"] > a["high"] and rb <= ra - min_rsi_delta
            hidden = b["high"] < a["high"] and rb >= ra + min_rsi_delta
            direction = "SELL"
        kind = "REGULAR" if regular else "HIDDEN" if hidden else None
        if kind:
            signals.append({"kind": kind, "direction": direction,
                            "timeframe": timeframe, "first_pivot_ms": a["start_ms"],
                            "second_pivot_ms": b["start_ms"], "first_rsi": round(ra, 3),
                            "second_rsi": round(rb, 3),
                            "confirmed_at_ms": bars[second + radius]["start_ms"] + step})
    return {"status": "READY", "signals": signals}
