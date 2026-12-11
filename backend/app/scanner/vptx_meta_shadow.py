"""Causal multi-scale structure and persistent auction research.

Independent research policy, never an entry gate in the live worker.
All windows count observations, not elapsed time; the thresholds are
predeclared research defaults, not calibrated probabilities.
"""
from collections import Counter
from math import isfinite
from statistics import median

SCALES = (8, 24, 64)
ATTACK_RESET_UNITS = 4.0


def multiscale(rows):
    """Compare disjoint price paths, not three votes from the same ticks."""
    prices = [r["price"] for r in rows[-sum(SCALES):]]
    if len(prices) != sum(SCALES) or any(not isfinite(p) or p <= 0 for p in prices):
        return {}
    result = {}
    for direction,side in (("BUY",1),("SELL",-1)):
        segments = {}
        end=len(prices)
        for length in SCALES:
            values=[side*p for p in prices[end-length:end]]
            end-=length
            steps=[abs(b-a) for a,b in zip(values,values[1:])]
            unit=max(.05,median([x for x in steps if x>0] or [0]),prices[-1]*.000005)
            move=values[-1]-values[0]
            path=sum(steps)
            segments[length]={"move_units":move/unit,
                              "efficiency":move/path if path else 0.0}
        slow,mid,fast=(segments[n] for n in (64,24,8))
        prior_adverse=slow["move_units"]<=-3 or mid["move_units"]<=-3
        persistent=mid["efficiency"]<=-.6 and fast["efficiency"]<=-.6 and fast["move_units"]<=-2
        recovery=prior_adverse and fast["move_units"]>0 and fast["efficiency"]>0
        result[direction]={"prior_adverse":prior_adverse,"persistent_continuation":persistent,
                           "recovery":recovery,"segments":segments}
    return result


class Auction:
    """Freeze a reference and count distinct completed adverse attacks.

    A breach is not a failed auction until price reclaims the frozen level.
    A new attack requires a separate breach following the reclaim. Actual
    large structural displacement retires the reference; no clock expiry.
    """
    def __init__(self):
        self.reference=None
        self.unit=None
        self.extreme=None
        self.in_attack=False
        self.failures=0
        self.last_depth=None
        self.weakening=False

    def observe(self,price,reference,unit,side):
        if reference is None or unit is None or not isfinite(unit) or unit<=0:
            return {"available":False,"failures":0,"weakening":False}
        oriented=side*price
        if self.reference is not None and abs(oriented-self.reference)>ATTACK_RESET_UNITS*self.unit:
            self.__init__()
        if self.reference is None:
            # Freeze only when a potential attack is actually observed.
            if oriented>=side*reference-.5*unit or oriented<side*reference-ATTACK_RESET_UNITS*unit:
                return {"available":True,"failures":0,"weakening":False}
            self.reference,self.unit=side*reference,unit
        if oriented<self.reference-.5*self.unit:
            if not self.in_attack:
                self.in_attack=True
                self.extreme=oriented
            else:
                self.extreme=min(self.extreme,oriented)
        elif self.in_attack and oriented>=self.reference:
            depth=self.reference-self.extreme
            self.weakening=self.last_depth is not None and depth<=self.last_depth
            self.last_depth=depth
            self.failures=min(255,self.failures+1)
            self.in_attack=False
        return {"available":True,"failures":self.failures,"weakening":self.weakening,
                "attack_active":self.in_attack,"reference":side*self.reference}


class MetaPolicy:
    """Price structure is one evidence family, quote pressure another.

    Existing research qualification is still mandatory. No score can
    override adverse continuation or fabricate missing flow evidence.
    """
    def __init__(self,symbols):
        self.auctions={s:{d:Auction() for d in ("BUY","SELL")} for s in symbols}
        self.counts={s:Counter() for s in symbols}

    def reset(self,symbol):
        self.auctions[symbol]={d:Auction() for d in ("BUY","SELL")}

    def observe(self,symbol,price,evidence):
        views={}
        for direction,side in (("BUY",1),("SELL",-1)):
            e=evidence.get(direction,{})
            auction=self.auctions[symbol][direction].observe(price,e.get("reference"),e.get("unit"),side)
            views[direction]={**e,"auction":auction}
        return views

    def gate(self,symbol,direction,evidence):
        counts=self.counts[symbol]
        structure=evidence.get("structure") or {}
        auction=evidence.get("auction") or {}
        if not structure:
            reason="STRUCTURE_UNAVAILABLE"
        elif evidence.get("continuation") is not False or structure["persistent_continuation"]:
            reason="CONTINUATION_OR_UNKNOWN_FLOW"
        elif auction.get("attack_active"):
            reason="UNRESOLVED_ATTACK"
        elif not (structure["prior_adverse"] and (structure["recovery"] or
                   (auction.get("failures",0)>=2 and auction.get("weakening")))):
            reason="STRUCTURAL_TRANSFER_NOT_OBSERVED"
        elif not (evidence.get("quote_pressure_agreement") is True or
                  evidence.get("cvd_divergence_proxy") is True):
            reason="INDEPENDENT_FLOW_OR_QUOTE_EVIDENCE_MISSING"
        else:
            reason="QUALIFIED"
        counts[direction+":"+reason]+=1
        return reason=="QUALIFIED"

    def report(self):
        return {s:dict(c) for s,c in self.counts.items()}
