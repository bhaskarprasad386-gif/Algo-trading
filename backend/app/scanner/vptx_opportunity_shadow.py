"""Offline research only: causal candle context and anticipatory opportunities.

Uses forward futures observations, provisional 1-minute closes and no
wall-clock expiry. No broker, storage, order or Telegram calls. Historical
revisions are not used to manufacture earlier opportunities. Thresholds are
research defaults, not calibrated probabilities or live trade rules.
"""
from collections import Counter
from math import isfinite
from app.scanner.vptx_microstructure_shadow import MicrostructureStudy
from app.scanner.vptx_meta_shadow import MetaPolicy
from app.scanner.vptx_context_shadow import ContextPolicy

from app.scanner.vptx_candle_context import (
    CandleContext, RSI_PERIOD, BB_PERIOD, WIDTH_RATIO, BAR_MS, width, wilder_rsi,
)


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
