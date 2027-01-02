"""Read-only VPT-X context: 60m decision and 180m 5m-RSI warmup.

Only forward exchange timestamps are accepted. A gap never creates synthetic bars.
The forming 1m/5m bars are provisional and excluded from confirmed pivots.
"""
from math import isfinite

MINUTE_MS = 60_000
WINDOW_MS = 180 * MINUTE_MS
DECISION_WINDOW_MS = 60 * MINUTE_MS
SYMBOLS = frozenset(("NIFTY", "BANKNIFTY"))
IST_OFFSET_MS = 330 * MINUTE_MS
DAY_MS = 24 * 60 * MINUTE_MS


class RollingContext:
    def __init__(self):
        self._minute = {}
        self._last_ms = None
        self._last_price = None

    def observe(self, source_ms, price):
        if not isinstance(source_ms, int) or isinstance(source_ms, bool):
            raise ValueError("invalid exchange timestamp")
        if not isinstance(price, (int, float)) or isinstance(price, bool) or not isfinite(price) or price <= 0:
            raise ValueError("invalid price")
        if self._last_ms is not None and source_ms < self._last_ms:
            raise ValueError("out-of-order exchange timestamp")
        # Never blend completed candles across different IST trading dates.
        if (self._last_ms is not None and
                (source_ms + IST_OFFSET_MS) // DAY_MS !=
                (self._last_ms + IST_OFFSET_MS) // DAY_MS):
            self._minute.clear()
        bucket = source_ms // MINUTE_MS
        start = bucket * MINUTE_MS
        bar = self._minute.get(start)
        if bar is None:
            bar = {"start_ms": start, "open": float(price), "high": float(price),
                   "low": float(price), "close": float(price), "observations": 0}
            self._minute[start] = bar
        bar["high"] = max(bar["high"], price)
        bar["low"] = min(bar["low"], price)
        bar["close"] = float(price)
        bar["observations"] += 1
        self._last_ms, self._last_price = source_ms, float(price)
        cutoff = source_ms - WINDOW_MS
        for old in list(self._minute):
            if old + MINUTE_MS <= cutoff:
                del self._minute[old]

    def snapshot(self):
        if self._last_ms is None:
            return {"status": "INSUFFICIENT_HISTORY", "one_minute": [],
                    "five_minute": [], "provisional_1m": None, "provisional_5m": None}
        current_1m = self._last_ms // MINUTE_MS * MINUTE_MS
        current_5m = self._last_ms // (5 * MINUTE_MS) * (5 * MINUTE_MS)
        complete_1m = [dict(b) for k, b in sorted(self._minute.items()) if k < current_1m]
        groups = {}
        for k, b in sorted(self._minute.items()):
            group = k // (5 * MINUTE_MS) * (5 * MINUTE_MS)
            g = groups.get(group)
            if g is None:
                g = {"start_ms": group, "open": b["open"], "high": b["high"],
                     "low": b["low"], "close": b["close"], "observations": 0,
                     "minute_count": 0}
                groups[group] = g
            g["high"] = max(g["high"], b["high"])
            g["low"] = min(g["low"], b["low"])
            g["close"] = b["close"]
            g["observations"] += b["observations"]
            g["minute_count"] += 1
        complete_5m = [dict(b) for k, b in sorted(groups.items())
                       if k < current_5m and b["minute_count"] == 5]
        return {"status": "READY" if len(complete_1m) >= 29 else "INSUFFICIENT_HISTORY",
                "one_minute": complete_1m[-60:],
                "five_minute": complete_5m[-36:],
                "provisional_1m": dict(self._minute[current_1m]),
                "provisional_5m": dict(groups[current_5m])}

    def structure(self):
        """Conservative observed swing context, not a trade trigger."""
        bars = self.snapshot()["five_minute"][-12:]
        if len(bars) < 4:
            return {"trend": "UNKNOWN", "reason": "INSUFFICIENT_5M_HISTORY"}
        recent, prior = bars[-2:], bars[-4:-2]
        if min(b["low"] for b in recent) > min(b["low"] for b in prior) and max(b["high"] for b in recent) > max(b["high"] for b in prior):
            return {"trend": "UPTREND", "reason": "HIGHER_HIGH_HIGHER_LOW"}
        if max(b["high"] for b in recent) < max(b["high"] for b in prior) and min(b["low"] for b in recent) < min(b["low"] for b in prior):
            return {"trend": "DOWNTREND", "reason": "LOWER_HIGH_LOWER_LOW"}
        return {"trend": "MIXED", "reason": "NO_CLEAR_STRUCTURE"}


class VPTXContextMemory:
    def __init__(self):
        self.symbols = {symbol: RollingContext() for symbol in SYMBOLS}

    def observe(self, symbol, source_ms, price):
        self.symbols[symbol].observe(source_ms, price)

    def snapshot(self, symbol):
        return self.symbols[symbol].snapshot()
