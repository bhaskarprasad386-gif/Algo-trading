"""Bounded causal provisional-candle evidence shared by live and replay."""
from collections import deque
from math import sqrt
from statistics import median

RSI_PERIOD = 14
BB_PERIOD = 20
BASELINE_PERIOD = 30
MIN_BASELINE = 10
WIDTH_RATIO = 1.15
RESET_RANGES = 1.5
BAR_MS = 60_000


def width(prices):
    mean = sum(prices) / len(prices)
    if mean <= 0:
        return 0.0
    return 4 * sqrt(sum((p - mean)**2 for p in prices) / len(prices)) / mean


def wilder_rsi(gain, loss):
    if gain == loss == 0:
        return 50.0
    return 100.0 if loss == 0 else 100 - 100/(1 + gain/loss)


class CandleContext:
    def __init__(self):
        self.bucket = None
        self.close = None
        self.closes = deque(maxlen=BB_PERIOD)
        self.widths = deque(maxlen=BASELINE_PERIOD)
        self.seed = []
        self.avg = None
        self.memory = {}

    def _next_rsi(self, price):
        if not self.closes:
            return None
        change = price - self.closes[-1]
        gain, loss = max(change, 0), max(-change, 0)
        if self.avg is not None:
            return tuple((a*(RSI_PERIOD-1)+b)/RSI_PERIOD for a,b in zip(self.avg,(gain,loss)))
        samples = self.seed + [(gain,loss)]
        if len(samples) == RSI_PERIOD:
            return tuple(sum(x[i] for x in samples)/RSI_PERIOD for i in (0,1))
        return None

    def _commit(self):
        avg = self._next_rsi(self.close)
        if self.closes and self.avg is None and avg is None:
            change = self.close - self.closes[-1]
            self.seed.append((max(change,0),max(-change,0)))
        if avg is not None:
            self.avg = avg
            self.seed.clear()
        self.closes.append(self.close)
        if len(self.closes) == BB_PERIOD:
            self.widths.append(width(self.closes))

    def observe(self, price, source_ms):
        bucket = source_ms // BAR_MS
        if self.bucket is not None and bucket < self.bucket:
            raise ValueError("context requires forward source order")
        if self.bucket is not None and bucket > self.bucket + 2:
            # Multi-minute missing buckets are unknown, not contiguous closes.
            # Keep raw stream processing; re-warm this optional indicator lane.
            self.closes.clear()
            self.widths.clear()
            self.seed.clear()
            self.avg = None
            self.memory.clear()
        elif self.bucket is not None and bucket != self.bucket:
            self._commit()
        self.bucket, self.close = bucket, price
        avg = self._next_rsi(price)
        rsi = wilder_rsi(*avg) if avg is not None else None
        prices = list(self.closes)[-(BB_PERIOD-1):] + [price]
        bbw = width(prices) if len(prices) == BB_PERIOD else None
        baseline = median(self.widths) if len(self.widths) >= MIN_BASELINE else None
        elevated = bool(bbw is not None and baseline is not None and baseline > 0 and
                        bbw >= WIDTH_RATIO*baseline)
        expanding = bool(bbw is not None and self.widths and bbw > self.widths[-1])
        # Memory belongs to a price episode, not to a time interval. New
        # adverse extremes extend it; a significant favorable excursion
        # retires it. No RSI recovery wait and no candle-close requirement.
        for direction, side in (("BUY",1),("SELL",-1)):
            old = self.memory.get(direction)
            retired = False
            if old is not None:
                if side*price < side*old["extreme"]:
                    old["extreme"] = price
                if side*(price-old["extreme"]) >= old["reset_distance"]:
                    self.memory.pop(direction)
                    retired = True
            extreme = rsi is not None and (rsi < 40 if side == 1 else rsi > 60)
            opposite = rsi is not None and (rsi > 60 if side == 1 else rsi < 40)
            if opposite:
                self.memory.pop(direction,None)
            if extreme and elevated and not retired and direction not in self.memory:
                # Band width in price units is a volatility scale, not a stop.
                self.memory[direction] = {"extreme":price, "rsi":rsi,
                    "reset_distance":max(.05, RESET_RANGES*bbw*price/4),
                    "emitted":False, "expansion_seen":expanding}
            elif extreme and elevated and expanding and direction in self.memory:
                # A simultaneous RSI extreme and BB expansion may last only
                # one observation. Preserve it for the same price episode.
                self.memory[direction]["expansion_seen"] = True
        return {"rsi":rsi,"bb_width":bbw,"baseline":baseline,
                "elevated":elevated,"expanding":expanding,
                "ready":rsi is not None and baseline is not None}


