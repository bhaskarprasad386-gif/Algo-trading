"""Offline research only: causal candle context and anticipatory opportunities.

Uses forward futures observations, provisional 1-minute closes and no
wall-clock expiry. No broker, storage, order or Telegram calls. Historical
revisions are not used to manufacture earlier opportunities. Thresholds are
research defaults, not calibrated probabilities or live trade rules.
"""
from collections import Counter, deque
from math import isfinite, sqrt
from statistics import median
from app.scanner.vptx_microstructure_shadow import MicrostructureStudy
from app.scanner.vptx_meta_shadow import MetaPolicy
from app.scanner.vptx_context_shadow import ContextPolicy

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
        if self.bucket is not None and bucket != self.bucket:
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


def anticipatory_candidate(candidate, direction, price, previous):
    """A stricter research opportunity before the existing pivot trigger.

    Actual inferred favorable volume, measured absorption and failed
    continuation are required. Book imbalance or RSI alone never qualify.
    """
    if previous is None or candidate["direction"] != direction:
        return None
    side = 1 if direction == "BUY" else -1
    p = candidate.get("opportunity_pressure") or {}
    a = candidate.get("opportunity_anchor") or {}
    components = candidate.get("opportunity_components") or {}
    if not (candidate["status"] in {"ARMED","WATCH"} and
            components.get("pattern_geometry",0) and
            components.get("adverse_impulse",0) and
            p.get("absorption") and p.get("failed_continuation") and
            p.get("micro_flow_coverage",0) >= .6 and
            p.get("micro_signed_share",0) > 0 and
            p.get("latest_favorable_volume",0) > p.get("latest_adverse_volume",0) and
            side*(price-previous) > 0):
        return None
    if not all(k in a for k in ("invalidation_price","entry_limit","micro_pivot","unit")):
        return None
    risk = side*(price-a["invalidation_price"])
    if not (isfinite(risk) and risk > 0 and side*(a["entry_limit"]-price) >= 0 and
            side*(price-a["micro_pivot"]) <= a.get("pivot_margin", .25*a["unit"])):
        return None
    return {"direction":direction,"pattern":candidate["pattern"],"price":price,
            "risk":risk,"invalidation":a["invalidation_price"]}


class OpportunityStudy:
    def __init__(self, symbols, horizon=64):
        self.symbols = tuple(symbols)
        self.horizon = horizon
        self.context = {s:CandleContext() for s in symbols}
        self.previous = {}
        self.active = {s:[] for s in symbols}
        self.counts = {s:Counter() for s in symbols}
        self.microstructure = MicrostructureStudy(self.symbols, horizon)
        self.meta = MicrostructureStudy(self.symbols, horizon, policy=MetaPolicy(self.symbols))
        self.cross_market = MicrostructureStudy(self.symbols, horizon, policy=ContextPolicy(self.symbols))

    def censor(self,symbol,reason):
        self.microstructure.censor(symbol,reason)
        self.meta.censor(symbol,reason)
        self.cross_market.censor(symbol,reason)
        if self.active[symbol]:
            self.counts[symbol]["CENSORED_"+reason] += len(self.active[symbol])
        self.active[symbol].clear()
        self.context[symbol] = CandleContext()
        self.previous.pop(symbol,None)

    def observe(self,symbol,price,source_ms,candidates,alerts,uncertain=None,microstructure=None):
        if uncertain:
            self.censor(symbol,uncertain)
            return
        counts = self.counts[symbol]
        context = self.context[symbol]
        view = context.observe(price,source_ms)
        counts["observations"] += 1
        counts["context_ready"] += int(view["ready"])
        counts["elevated_volatility"] += int(view["elevated"])
        remaining = []
        for item in self.active[symbol]:
            item["samples"] += 1
            side = 1 if item["direction"] == "BUY" else -1
            if not item["baseline_seen"] and any(a["status"]=="TRIGGERED" and a["direction"]==item["direction"] for a in alerts):
                counts["later_baseline_entry"] += 1
                counts["baseline_lead_observations_total"] += item["samples"]
                item["baseline_seen"] = True
            move = side*(price-item["price"])/item["risk"]
            outcome = ("INVALIDATION_FIRST" if side*(price-item["invalidation"])<=0 else
                       "TARGET_FIRST" if move>=1 else
                       "NO_TOUCH" if item["samples"]>=self.horizon else None)
            if outcome:
                counts[outcome] += 1
            else:
                remaining.append(item)
        self.active[symbol] = remaining
        # One opportunity per direction per remembered episode, not per pattern.
        for direction, memory in context.memory.items():
            if memory["emitted"]:
                continue
            qualified = [x for c in candidates if
                         (x:=anticipatory_candidate(c,direction,price,self.previous.get(symbol))) is not None]
            if qualified and not any(a["status"]=="TRIGGERED" and a["direction"]==direction for a in alerts):
                # Deterministic minimum risk, then pattern name; not chosen by outcomes.
                item = min(qualified,key=lambda x:(x["risk"],x["pattern"]))
                memory["emitted"] = True
                counts["opportunities"] += 1
                self.active[symbol].append({**item,"samples":0,"baseline_seen":False})
        self.microstructure.observe(symbol,price,self.previous.get(symbol),context.memory,
                                    candidates,alerts,microstructure or {},anticipatory_candidate)
        self.meta.observe(symbol,price,self.previous.get(symbol),context.memory,
                          candidates,alerts,microstructure or {},anticipatory_candidate)
        self.cross_market.observe(symbol,price,self.previous.get(symbol),context.memory,
                                  candidates,alerts,microstructure or {},anticipatory_candidate)
        self.previous[symbol] = price

    def report(self):
        for symbol in self.symbols:
            self.censor(symbol,"CAPTURE_ENDED")
        return {"research_only":True,"bar_ms":BAR_MS,"rsi_period":RSI_PERIOD,
                "bb_period":BB_PERIOD,"width_ratio_research_default":WIDTH_RATIO,
                "horizon_forward_observations":self.horizon,
                "target":"first subsequent forward price at +1 frozen invalidation-distance unit",
                "context":"forward futures observations only; provisional candle, no gap filling",
                "baseline_lead_definition":"later same-direction existing entry before or at first-touch resolution; not a matched trade",
                "microstructure_study":self.microstructure.report(),
                "meta_decision_study":self.meta.report(),
                "cross_market_decision_study":self.cross_market.report(),
                "symbols":{s:self._summary(self.counts[s]) for s in self.symbols}}

    @staticmethod
    def _summary(counts):
        wins, losses = counts["TARGET_FIRST"], counts["INVALIDATION_FIRST"]
        n = wins + losses
        leads = counts["later_baseline_entry"]
        return {**dict(counts),
                "target_first_fraction_of_resolved":wins/n if n else None,
                "mean_lead_forward_observations":counts["baseline_lead_observations_total"]/leads if leads else None,
                "censored":sum(v for k,v in counts.items() if k.startswith("CENSORED_"))}
