"""Independent, bounded positioning analytics. No I/O or wall-clock gates.

Positioning is an inference from same-contract futures price and OI changes,
not evidence of individual traders' opening/closing intent. Microstructure
uses normalized quote proxies; missing inputs never become invented trades.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from math import isfinite
from functools import lru_cache
from statistics import median
from datetime import datetime
from zoneinfo import ZoneInfo
from app.scanner.vptx_incremental_tape import IncrementalTape
from .oi_confirmation import confirmation

SYMBOLS = ("NIFTY", "BANKNIFTY")
REGIMES = ("SHORT_COVERING", "LONG_UNWINDING", "LONG_BUILD_UP", "SHORT_BUILD_UP")
DIRECTION = {"SHORT_COVERING": 1, "LONG_UNWINDING": -1,
             "LONG_BUILD_UP": 1, "SHORT_BUILD_UP": -1}
CAPACITY = 180
FEATURE_WINDOW = 48
OI_CAPACITY = 128
IST = ZoneInfo("Asia/Kolkata")


def num(value):
    try:
        return float(value) if type(value) in (int, float) and isfinite(value) and abs(value) <= 1e15 else None
    except (OverflowError, ValueError):
        return None


def key(row):
    return (row.get("canonical_ns") or row.get("timestamp_ns") or 0,
            row.get("received_ns") or 0, row.get("sequence") or 0)


def valid_price(row):
    price = num(row.get("price"))
    return bool(row.get("key") and key(row)[0] > 0 and price is not None and price > 0)


@lru_cache(maxsize=8)
def _source_day(day_number):
    try:
        return datetime.fromtimestamp(day_number*86400-19800, IST).date().isoformat()
    except (ValueError, OverflowError, OSError):
        return None


def epoch(row):
    # Source session date is identity, not a freshness cutoff. A delayed
    # tick from the current epoch remains eligible regardless of its age.
    day = _source_day((key(row)[0]//1_000_000_000+19800)//86400)
    return row.get("key"), row.get("session"), row.get("expiry"), day


def spread(row):
    bid, ask = num(row.get("bid")), num(row.get("ask"))
    return ask - bid if bid is not None and ask is not None and 0 < bid < ask else None


def interval(a, b):
    p, q = num(a["price"]), num(b["price"])
    av, bv = num(a.get("volume")), num(b.get("volume"))
    volume = bv - av if av is not None and bv is not None and 0 <= av <= bv else None
    bid, ask = num(a.get("bid")), num(a.get("ask"))
    side = 0
    sp = spread(a)
    if sp is not None and sp / p <= .001 and volume:
        if q >= ask and q > p:
            side = 1
        elif q <= bid and q < p:
            side = -1
    return {"move": q - p, "volume": volume, "buy": volume if side == 1 else 0.,
            "sell": volume if side == -1 else 0., "price": q, "prior_spread":sp}


def clip(x):
    return min(1., max(0., x))


def positioning(price_delta, oi_delta):
    if price_delta is None or oi_delta is None or price_delta == 0 or oi_delta == 0:
        return None
    if price_delta > 0:
        return "LONG_BUILD_UP" if oi_delta > 0 else "SHORT_COVERING"
    return "SHORT_BUILD_UP" if oi_delta > 0 else "LONG_UNWINDING"


class OIChanges:
    """Retain first and last observation of each distinct OI run.

    Repeated OI values do not move the price anchor at the beginning of the
    interval. This remains useful across thousands of unchanged quote ticks.
    Late observations are inserted by source identity and coalesced, not
    treated as a new latest OI print. Count bounds, never age bounds.
    """
    def __init__(self):
        self.rows = []
        self._evidence_cache = None

    def insert(self, row):
        value = num(row.get("oi"))
        if value is None or value < 0:
            return
        self.insert_sample((key(row), value, float(row["price"])))

    def insert_sample(self, sample):
        value = sample[1]
        rows = self.rows
        if not rows or sample[0] > rows[-1][0]:
            # Strictly forward observations need no sort/coalesce pass.
            # A distinct value starts a new run; equal values preserve
            # its first observation and only replace the optional tail.
            if len(rows)>1 and rows[-1][1]==rows[-2][1]==value:
                rows[-1]=sample
            else:
                self._evidence_cache = None
                rows.append(sample)
                if len(rows)>OI_CAPACITY:
                    del rows[0]
            return
        self._evidence_cache = None
        i = bisect_left([r[0] for r in rows], sample[0])
        if i < len(rows) and rows[i][0] == sample[0]:
            rows[i] = sample
        else:
            rows.insert(i, sample)
        compact = []
        for item in rows:
            if len(compact) > 1 and compact[-1][1] == compact[-2][1] == item[1]:
                compact[-1] = item
            else:
                compact.append(item)
        self.rows = compact[-OI_CAPACITY:]

    def evidence(self):
        # A repeated OI tail leaves all distinct-print anchors unchanged.
        # Return a copy so callers cannot mutate cached source evidence.
        if self._evidence_cache is None:
            self._evidence_cache = self._calculate_evidence()
        return self._evidence_cache.copy()

    def _calculate_evidence(self):
        if not self.rows:
            return {"value": None, "delta": None, "price_delta": None, "classification": None,
                    "source_ns": None, "interval_start_ns": None,
                    "interval_seconds":None,"velocity":None,"acceleration":None,
                    "previous_delta":None,"previous_velocity":None,"previous_classification":None,
                    "dynamics":"UNAVAILABLE","same_quadrant_continuation":False,"change_pct":None}
        last = self.rows[-1]
        current = next((i for i in range(len(self.rows)-1, -1, -1)
                        if self.rows[i][1] != last[1]), -1)
        start = self.rows[current+1]
        prior = None
        if current >= 0:
            prior = self.rows[current]
            if current > 0 and self.rows[current-1][1] == prior[1]:
                prior = self.rows[current-1]
        delta = start[1]-prior[1] if prior else None
        change = start[2]-prior[2] if prior else None
        # Distinct OI-run anchors are already count-bounded. Only the last
        # three runs are needed; repeated OI ticks cannot inflate velocity.
        previous = None
        if prior is not None:
            prior_index = current - int(current > 0 and self.rows[current-1][1] == self.rows[current][1])
            if prior_index > 0:
                k = prior_index-1
                if k > 0 and self.rows[k-1][1] == self.rows[k][1]:
                    k -= 1
                previous = self.rows[k]
        seconds = (start[0][0]-prior[0][0])/1e9 if prior else None
        prior_seconds = (prior[0][0]-previous[0][0])/1e9 if previous else None
        velocity = delta/seconds if seconds is not None and seconds > 0 else None
        prior_delta = prior[1]-previous[1] if previous else None
        prior_velocity = prior_delta/prior_seconds if prior_seconds is not None and prior_seconds > 0 else None
        acceleration = ((velocity-prior_velocity)/((seconds+prior_seconds)/2)
                        if velocity is not None and prior_velocity is not None else None)
        classification = positioning(change, delta)
        prior_classification = positioning(prior[2]-previous[2], prior_delta) if previous else None
        dynamics = ("UNAVAILABLE" if velocity is None else
                    "FIRST_CHANGE" if prior_velocity is None else
                    "OI_DIRECTION_CHANGED" if delta*prior_delta < 0 else
                    "ACCELERATING" if abs(velocity)>abs(prior_velocity) else
                    "DECELERATING" if abs(velocity)<abs(prior_velocity) else "STEADY")
        return {"value": last[1], "delta": delta, "price_delta": change,
                "classification": classification, "source_ns": start[0][0],
                "interval_start_ns": prior[0][0] if prior else None,
                "interval_seconds":seconds,"velocity":velocity,"acceleration":acceleration,
                "previous_delta":prior_delta,"previous_velocity":prior_velocity,
                "previous_classification":prior_classification,"dynamics":dynamics,
                "same_quadrant_continuation":bool(classification and classification==prior_classification),
                "change_pct":100*delta/prior[1] if prior and prior[1]>0 else None}


class Lane:
    def __init__(self):
        self.epoch = None
        self.tape = IncrementalTape([], key=key, classifier=interval)
        self.oi = OIChanges()
        self.observations = self.late = self.outside_window = self.partial = 0

    def reset(self, identity):
        self.__init__()
        self.epoch = identity

    def add(self, row):
        self.observations += 1
        if not valid_price(row):
            self.partial += 1
            return False
        if self.epoch != epoch(row):
            self.partial += 1
            return False
        forward, retained = self.tape.insert(row)
        self.late += int(not forward)
        self.outside_window += int(not retained)
        # Even an observation outside the price window may revise OI context.
        self.oi.insert(row)
        return forward


def _price_metrics(lane, *, project=True):
    rows = lane.tape.rows[-FEATURE_WINDOW:]
    edges = lane.tape.intervals[-(FEATURE_WINDOW-1):]
    if len(rows) < 12:
        return None
    prices = [float(r["price"]) for r in rows]
    p = prices[-1]
    ref = edges[:-5]
    moves = sorted(abs(e["move"]) for e in ref)
    spreads = [e["prior_spread"] for e in ref if e["prior_spread"] is not None]
    def sorted_median(values):
        n=len(values)
        mid=n//2
        return values[mid] if n%2 else (values[mid-1]+values[mid])/2
    typical = sorted_median(moves) if moves else 0.
    unit = max(.05, typical, median(spreads) if spreads else .05)
    fast = p-prices[-6]
    slow = p-prices[0]
    path = sum([abs(e["move"]) for e in edges])
    efficiency = abs(slow)/path if path else 0.
    # Use only preceding intervals for noise calibration. Zero moves still
    # contribute to the tape but cannot shrink the excursion buffer.
    moving = [x for x in moves if x > 1e-9]
    typical_nonzero = sorted_median(moving) if moving else unit
    upper = moving[3*(len(moving)-1)//4] if moving else unit
    dispersion = min(3., max(1., upper/max(.05,typical_nonzero)))
    noise_buffer = unit*(1+.5*(1-efficiency)*(dispersion-1))
    recent_path = sum([abs(e["move"]) for e in edges[-5:]])
    expansion = recent_path / max(5*unit, .25)
    regime = ("CHAOTIC_EVENT" if expansion > 5 and efficiency < .25 else
              "VOLATILITY_EXPANSION" if expansion > 2.5 else
              "TRENDING" if efficiency > .55 and abs(slow) > 3*unit else "BALANCED")
    reference = prices[:-5]
    low, high = min(reference[-24:]), max(reference[-24:])
    # A candidate must cross the reference and return to its prior side;
    # being already beyond a level is not a sweep.
    recent_prices = prices[-6:]
    bull_reclaim = any(a>=low and b<low-unit/2 for a,b in zip(recent_prices,recent_prices[1:])) and p>low
    bear_reclaim = any(a<=high and b>high+unit/2 for a,b in zip(recent_prices,recent_prices[1:])) and p<high
    recent = edges[-8:]
    volume = sum([e["volume"] or 0 for e in recent])
    buy, sell = sum([e["buy"] for e in recent]), sum([e["sell"] for e in recent])
    classified = (buy+sell)/volume if volume else 0.
    delta = (buy-sell)/(buy+sell) if buy+sell else None
    bq, aq = num(rows[-1].get("bid_qty")), num(rows[-1].get("ask_qty"))
    imbalance = (bq-aq)/(bq+aq) if bq is not None and aq is not None and min(bq,aq)>=0 and bq+aq>0 else None
    sp = spread(rows[-1])
    quote_quality = sp is not None and sp/p <= .001 and imbalance is not None
    # Absorption proxy: independently observed adverse side has meaningful
    # inferred volume but little adverse progress, then price turns.
    adverse = recent[:-3]
    old_buy,old_sell = sum([e["buy"] for e in adverse]),sum([e["sell"] for e in adverse])
    old_total = sum([e["volume"] or 0 for e in adverse])
    old_move = sum([e["move"] for e in adverse])
    turn = sum([e["move"] for e in recent[-3:]])
    bull_absorb = old_total>0 and old_sell/old_total>=.45 and old_move>=-unit and turn>unit/2
    bear_absorb = old_total>0 and old_buy/old_total>=.45 and old_move<=unit and turn< -unit/2
    v = sum([e["volume"] or 0 for e in edges])
    vwap = sum([e["price"]*(e["volume"] or 0) for e in edges])/v if v else None
    m = {"price":p, "unit":unit, "fast":fast, "slow":slow, "efficiency":efficiency,
            "regime":regime, "expansion":expansion, "low":low, "high":high,
            "invalidation_buffer":noise_buffer,
            "bull_reclaim":bull_reclaim, "bear_reclaim":bear_reclaim, "flow":delta,
            "flow_coverage":classified, "imbalance":imbalance if quote_quality else None,
            "quote_quality":quote_quality, "spread_bps":sp/p*10000 if sp is not None else None,
            "window_vwap":vwap, "typical_move":typical, "recent_buy_volume":buy,
            "recent_sell_volume":sell, "window_observations":len(rows),
            "buy_absorption_proxy":bull_absorb, "sell_absorption_proxy":bear_absorb}
    # Prior-only microstructure. Latest interval must carry actual inferred
    # traded volume; book sizes or a repeated cumulative print are not trades.
    m.update({"micro_high":max(prices[-4:-1]),"micro_low":min(prices[-4:-1]),
              "latest_buy_volume":edges[-1]["buy"],"latest_sell_volume":edges[-1]["sell"],
              "latest_move":edges[-1]["move"]})
    if project:
        # Quote-depth changes are replenishment/depletion proxies, never
        # proof of hidden liquidity or order cancellations.
        def depths(name):
            return [x for r in rows[-8:] if (x:=num(r.get(name))) is not None and x>=0]
        bids,asks = depths("bid_qty"),depths("ask_qty")
        def depletion(q):
            return (1-q[-1]/max(q)) if len(q)>=3 and max(q)>0 else None
        def refill(q):
            return (q[-1]/max(q) - min(q)/max(q)) if len(q)>=3 and max(q)>0 else None
        m.update({"bid_depletion":depletion(bids),"ask_depletion":depletion(asks),
                  "bid_refill":refill(bids),"ask_refill":refill(asks),
                  "buy_impact":max(0.,fast)/buy if buy>0 else None,
                  "sell_impact":max(0.,-fast)/sell if sell>0 else None})
    return m


def features(future, spot, other_future, *, project=True):
    m = _price_metrics(future,project=project)
    if m is None:
        return None
    future_rows = future.tape.rows
    # Match by instrument/date and source ordering, never by maximum age.
    # The aligned prior spot must precede the corresponding future sample.
    spot_rows = spot.tape.rows if spot.epoch and spot.epoch[-1] == future.epoch[-1] else []
    spot_keys = spot.tape.keys if spot_rows else []
    def asof(row):
        i = bisect_right(spot_keys, (key(row)[0],float("inf"),float("inf")))-1
        return float(spot_rows[i]["price"]) if i >= 0 else None
    s0, s1 = asof(future_rows[-6]), asof(future_rows[-1])
    basis = m["price"]-s1 if s1 is not None else None
    basis_move = (m["fast"]-(s1-s0)) if s0 is not None and s1 is not None else None
    m.update({"spot_price":s1,"basis":basis,"basis_change":basis_move})
    if project:
        earlier = asof(future_rows[-11])
        prior_basis_move = (float(future_rows[-6]["price"])-float(future_rows[-11]["price"])-(s0-earlier)
                            if s0 is not None and earlier is not None else None)
        basis_accel = basis_move-prior_basis_move if basis_move is not None and prior_basis_move is not None else None
        other = other_future.tape.rows
        cross_end = bisect_right(other_future.tape.keys,(key(future_rows[-1])[0],float("inf"),float("inf")))
        cross = (float(other[cross_end-1]["price"])-float(other[cross_end-6]["price"])
                 if cross_end>=6 and other_future.epoch[-1]==future.epoch[-1] else None)
        m.update({"basis_acceleration":basis_accel, "cross_move":cross})
    return m


def directional_scores(m):
    """Two independent positive-evidence channels, capped correlated inputs."""
    result = {}
    unit = m["unit"]
    for side in (1, -1):
        impulse = clip(side*m["fast"]/(3*unit))
        displacement = clip(side*m["slow"]/(8*unit))
        reclaim = m["bull_reclaim"] if side==1 else m["bear_reclaim"]
        flow = clip(side*m["flow"])*m["flow_coverage"] if m["flow"] is not None else None
        depth = clip(side*m["imbalance"]) if m["imbalance"] is not None else None
        lead = clip(side*m["basis_change"]/(3*unit)) if m["basis_change"] is not None else None
        absorption = m["buy_absorption_proxy"] if side==1 else m["sell_absorption_proxy"]
        vwap = clip(side*(m["price"]-m["window_vwap"])/(3*unit)) if m["window_vwap"] is not None else None
        # Direction scores are falsifiable evidence scores, not probabilities.
        # Price-derived evidence shares one cap; flow is inferred, not native.
        groups = {"price_pressure":max(impulse,.65*displacement),
                  # Session levels are observed, not exchange-certified. A
                  # session sweep shares the existing liquidity cap.
                  "liquidity":(m["bull_trap" if side==1 else "bear_trap"]["quality"]
                      if ("bull_trap" if side==1 else "bear_trap") in m else
                      max(1. if reclaim else 0., .5 if m.get(
                          "session_bull_reclaim" if side==1 else "session_bear_reclaim") else 0.)),
                  "quote_flow":max(flow or 0., .65*(depth or 0.), .8 if absorption else 0.) if flow is not None or depth is not None else None,
                  "futures_lead":lead, "volume_structure":vwap}
        weights = {"price_pressure":40,"liquidity":15,"quote_flow":20,"futures_lead":15,"volume_structure":10}
        score = sum(weights[k]*v for k,v in groups.items() if v is not None)
        # Small cross-index informational confirmation is not another score.
        result[side] = {"score":round(score,1),"groups":groups,
                        "coverage":sum(weights[k] for k,v in groups.items() if v is not None)/100,
                        "supporting_groups":sum(v is not None and v >= .25 for v in groups.values())}
    return result


def structural_invalidation(m, side):
    buffer = m.get("invalidation_buffer", m["unit"])
    return min(m["low"],m["price"]-buffer) if side==1 else max(m["high"],m["price"]+buffer)


@dataclass
class Setup:
    state: str = "IDLE"
    direction: int = 0
    pivot: float | None = None
    invalidation: float | None = None
    entry_limit: float | None = None
    source_ns: int | None = None
    score_at_arm: float = 0.
    best_score: float = 0.
    arm_unit: float | None = None
    attempted_break: bool = False
    weak_observations: int = 0
    candidate_side: int = 0
    candidate_count: int = 0
    retired_geometry: dict = field(default_factory=dict)
    armed_geometry: tuple | None = None
    last_reason: str | None = None
    sequence: int = 0
    alerts: list = field(default_factory=list)

    def emit(self, state, stamp, price, label, score, reason=None, *, oi_confirmation=None):
        if state in {"INVALIDATED", "MISSED"} and self.pivot is not None:
            self.retired_geometry[self.direction] = self.armed_geometry or (self.pivot, self.invalidation, self.arm_unit)
            self.candidate_side = self.candidate_count = self.weak_observations = 0
        self.state = state
        self.last_reason = reason
        self.sequence += 1
        self.alerts = (self.alerts + [{"ordinal":self.sequence, "state":state,
            "direction":"BULLISH" if self.direction==1 else "BEARISH",
            "positioning":label, "source_ns":stamp, "price":price, "score":score,"reason":reason,
            "trigger_level":self.pivot,"invalidation_level":self.invalidation,"entry_limit":self.entry_limit,
            **({"oi_confirmation":oi_confirmation} if oi_confirmation is not None else {})}])[-24:]

    def step(self, m, scores, oi, stamp, *, actionable, readiness=None, micro_readiness=None):
        side = 1 if scores[1]["score"] > scores[-1]["score"] else -1
        score = scores[side]["score"]
        conflict = min(scores[1]["score"],scores[-1]["score"]) >= 35
        p = m["price"]
        label = oi["classification"]
        if label and (DIRECTION[label] != side or self.source_ns is None or
                      oi["source_ns"] is None or not self.source_ns <= oi["source_ns"] <= stamp):
            label = None
        if not actionable:
            return
        if self.state in {"PRE_IMPULSE","TRIGGERED","ACTIVE","ACCELERATION","EXHAUSTION"}:
            own = scores[self.direction]["score"]
            crossed = p < self.invalidation if self.direction==1 else p > self.invalidation
            weak = conflict or (side != self.direction and score >= 52) or (self.state=="PRE_IMPULSE" and own<20)
            self.weak_observations = min(2, self.weak_observations+1) if weak else 0
            if crossed or self.weak_observations >= 2:
                self.emit("INVALIDATED",stamp,p,None,own,
                          "STRUCTURAL_INVALIDATION" if crossed else "DIRECTIONAL_CONFLICT" if conflict else "PRESSURE_REVERSED")
                return
            if self.state == "PRE_IMPULSE":
                trigger = p > self.pivot if self.direction==1 else p < self.pivot
                # Keep fixed levels; confirmation never re-labels an old
                # directional watch as a certain OI classification.
                if trigger and self.direction*(p-self.entry_limit)>1e-8:
                    self.emit("MISSED",stamp,p,None,own,"NO_CHASE_BOUNDARY")
                elif trigger:
                    self.attempted_break=True
                    q=(readiness(self.direction) if callable(readiness) else readiness[self.direction]) if readiness is not None else None
                    ready=q is None or q["trigger_ready"]
                    if not weak and m["quote_quality"] and own >= 48 and ready:
                        proof = confirmation(oi,label,self.source_ns,stamp) if label is not None and side==self.direction else None
                        if proof is not None:
                            self.emit("TRIGGERED",stamp,p,label,own,"STRUCTURE_AND_OI_CONFIRMED",oi_confirmation=proof)
                        else:
                            self.last_reason="OI_CONFIRMATION_PENDING"
                    elif q is not None:
                        self.last_reason=next(iter(q["trigger_reasons"]),"BREAK_PENDING")
                elif (self.attempted_break and self.direction*(p-self.pivot)<=-.25*(self.arm_unit or m["unit"])):
                    self.emit("INVALIDATED",stamp,p,None,own,"FAILED_BREAKOUT")
                elif (micro_readiness is not None and not self.attempted_break
                      and not weak and side==self.direction and own>=48 and m["quote_quality"]
                      and label is not None):
                    # Only a forward, previously armed setup may take an
                    # earlier micro pivot. The actual distinct futures OI
                    # print must already confirm this setup.
                    proof=confirmation(oi,label,self.source_ns,stamp)
                    if proof is not None:
                        q=micro_readiness(side)
                        micro=q.get("direct_pivot")
                        unit=self.arm_unit or m["unit"]
                        if (q.get("direct_entry_ready") is True and micro is not None
                                and side*(micro-self.invalidation)>0
                                and side*(self.pivot-micro)>0
                                and max(.05,.15*unit)<=side*(p-micro)<=2*unit
                                and side*(p-self.entry_limit)<=1e-8):
                            # Freeze the actual entry geometry for every
                            # subsequent transition. Preserve original arm
                            # geometry separately for structural rearm.
                            self.armed_geometry=self.armed_geometry or (self.pivot,self.invalidation,self.arm_unit)
                            self.pivot=micro
                            self.entry_limit=side*min(side*self.entry_limit,side*micro+2*unit)
                            self.emit("TRIGGERED",stamp,p,label,own,"MICRO_PIVOT_AND_OI_CONFIRMED",oi_confirmation=proof)
            elif self.state == "TRIGGERED":
                if self.direction*(p-self.pivot)<=-.5*(self.arm_unit or m["unit"]):
                    self.emit("INVALIDATED",stamp,p,None,own,"FAILED_FOLLOW_THROUGH")
                elif self.direction*(p-self.pivot) >= (self.arm_unit or m["unit"]) and own >= 40:
                    self.emit("ACTIVE",stamp,p,label if side==self.direction else None,own,"FOLLOW_THROUGH")
            elif self.state != "EXHAUSTION" and own < self.best_score-25:
                self.emit("EXHAUSTION",stamp,p,None,own,"PRESSURE_DECAY")
            elif self.state == "ACTIVE" and own >= self.score_at_arm+15:
                self.emit("ACCELERATION",stamp,p,label if side==self.direction else None,own,"PRESSURE_ACCELERATED")
            self.best_score = max(self.best_score,own)
            return
        if self.state in {"INVALIDATED","MISSED"}:
            # Do not chase the same setup. A genuinely opposing pressure
            # regime can rearm once the invalidated side has weakened.
            retired = self.retired_geometry.get(side)
            fresh_geometry = False
            if retired is not None:
                old_pivot, old_invalid, old_unit = retired
                distance = max(old_unit or m["unit"], m["unit"])
                new_pivot = m["high"] if side==1 else m["low"]
                new_invalid = structural_invalidation(m, side)
                fresh_geometry = abs(new_pivot-old_pivot)>=distance and abs(new_invalid-old_invalid)>=distance
            if score < 40 or fresh_geometry or (side != self.direction and scores[self.direction]["score"] < 35):
                self.state = "IDLE"
                self.direction = 0
                self.pivot = self.invalidation = self.entry_limit = self.source_ns = self.arm_unit = None
                self.attempted_break=False
                self.armed_geometry=None
                self.last_reason=None
            else:
                return
        if conflict:
            self.candidate_side = self.candidate_count = 0
            self.state = "CONFLICT"
            self.last_reason="DIRECTIONAL_CONFLICT"
            return
        self.state = "PRESSURE_BUILDING" if score>=32 else "PRECONDITION" if score>=20 else "IDLE"
        if (score >= 48 and scores[side]["supporting_groups"] >= 2 and
                scores[side]["coverage"] >= .60 and m["regime"] != "CHAOTIC_EVENT"):
            pivot = m["high"] if side==1 else m["low"]
            # A move that has already crossed the structure level is not
            # advertised as an early warning. Wait for a new setup.
            if (side==1 and p>=pivot) or (side==-1 and p<=pivot):
                self.candidate_side = self.candidate_count = 0
                self.last_reason="STRUCTURE_ALREADY_CROSSED"
                return
            if readiness is not None:
                q=readiness(side) if callable(readiness) else readiness[side]
                self.last_reason=next(iter(q["arm_reasons"]),"ARM_READY")
                if not q["arm_ready"]:
                    self.candidate_side = self.candidate_count = 0
                    return
                retired = self.retired_geometry.get(side)
                if retired is not None:
                    old_pivot, old_invalid, old_unit = retired
                    distance = max(old_unit or m["unit"], m["unit"])
                    if abs(pivot-old_pivot) < distance or abs((structural_invalidation(m, side))-old_invalid) < distance:
                        self.candidate_side = self.candidate_count = 0
                        self.last_reason="STRUCTURAL_RESET_PENDING"
                        return
                self.candidate_count = min(2, self.candidate_count+1) if self.candidate_side == side else 1
                self.candidate_side = side
                if self.candidate_count < 2:
                    self.last_reason="PRESSURE_PERSISTENCE_PENDING"
                    return
            self.direction, self.pivot = side,pivot
            self.invalidation = structural_invalidation(m, side)
            self.entry_limit = pivot + side*2*m["unit"]
            self.source_ns = stamp
            self.arm_unit=m["unit"]
            self.armed_geometry=(self.pivot,self.invalidation,self.arm_unit)
            self.attempted_break=False
            self.candidate_side = self.candidate_count = self.weak_observations = 0
            self.score_at_arm = self.best_score = score
            self.emit("PRE_IMPULSE",stamp,p,None,score,"PRESSURE_BEFORE_STRUCTURE")
        elif readiness is not None:
            self.candidate_side = self.candidate_count = 0
            self.last_reason="CHAOTIC_STRUCTURE" if m["regime"]=="CHAOTIC_EVENT" else "INSUFFICIENT_EVIDENCE"
