"""Independent, streaming replay quality metrics; never used for admission.

Each opportunity is a non-overlapping fixed-anchor price excursion within a
predeclared receive-clock horizon. An alert covers it only if same direction,
strictly before threshold crossing, and within the first half of the excursion.
This is an explicit proxy, not all market impulses or trading P&L.
"""
from collections import Counter
from math import isfinite
from dataclasses import dataclass

NS=1_000_000_000
MAX_PENDING=600

def positive(x):
    return type(x) in (int,float) and isfinite(x) and x>0

@dataclass(slots=True)
class Pending:
    stamp:int
    entry:float
    stop:float
    target:float
    side:int
    mfe:float=0.
    mae:float=0.

class QualityAudit:
    def __init__(self,move_points,horizon_seconds=180):
        if not positive(move_points) or not positive(horizon_seconds) or horizon_seconds>3600:
            raise ValueError("explicit positive replay measurement parameters required")
        self.move=float(move_points)
        self.horizon=int(horizon_seconds*NS)
        if self.horizon<=0:
            raise ValueError("invalid replay horizon")
        self.counts=Counter()
        self.gates=Counter()
        self.only_gate=Counter()
        self.pending=[]
        self.anchor=None
        self.anchor_ns=None
        self.last_ns=None
        self.matches={}
        self.lead_ns=0
        self.mfe=self.mae=0.

    def _start(self,stamp,price):
        self.anchor=price
        self.anchor_ns=stamp
        self.matches={}

    def boundary(self):
        self.counts["path_censored"]+=len(self.pending)
        self.pending=[]
        if self.anchor is not None:
            self.counts["opportunity_censored"]+=1
        self.anchor=self.anchor_ns=self.last_ns=None
        self.matches={}

    def evaluate(self,result):
        self.counts["evaluations"]+=1
        gates=result.get("confirmation_gates")
        if isinstance(gates,dict):
            self.counts["confirmation_gate_evaluations"]+=1
            failed=[k for k,v in gates.items() if v is not True]
            self.gates.update(failed)
            if len(failed)==1:
                self.only_gate.update(failed)
        if result.get("eligible") is True:
            self.counts["eligible"]+=1
            if result.get("publication_ready") is not True:
                self.counts["eligible_not_publication_ready"]+=1

    def admit(self,result,stamp):
        self.counts["admitted"]+=1
        entry,stop,target=(result.get(k) for k in ("entry","invalidation","target_1"))
        side={"BUY":1,"SELL":-1}.get(result.get("direction"))
        if not side or not all(positive(v) for v in (entry,stop,target)) or not side*(entry-stop)>0 or not side*(target-entry)>0:
            self.counts["invalid_geometry"]+=1
            return
        if len(self.pending)>=MAX_PENDING:
            self.counts["path_capacity_censored"]+=1
        else:
            self.pending.append(Pending(stamp,entry,stop,target,side))
        if (self.anchor is not None and self.anchor_ns<=stamp<self.anchor_ns+self.horizon
                and 0<=side*(entry-self.anchor)<=self.move/2
                and side not in self.matches):
            self.matches[side]=stamp

    def spot(self,stamp,price):
        if type(stamp) is not int or stamp<=0 or not positive(price):
            self.boundary()
            return
        if self.last_ns is not None and stamp<=self.last_ns:
            return
        self.last_ns=stamp
        remaining=[]
        for row in self.pending:
            if stamp<=row.stamp:
                remaining.append(row)
                continue
            if stamp-row.stamp>self.horizon:
                # No invented first touch between observations.
                self.counts["path_horizon_unresolved"]+=1
                continue
            move=row.side*(price-row.entry)
            row.mfe=max(row.mfe,move)
            row.mae=max(row.mae,-move)
            if row.side*(price-row.stop)<=0:
                outcome="stop_first"
            elif row.side*(price-row.target)>=0:
                outcome="target_first"
            else:
                remaining.append(row)
                continue
            self.counts[outcome]+=1
            self.mfe+=row.mfe
            self.mae+=row.mae
        self.pending=remaining
        if self.anchor is None:
            self._start(stamp,price)
            return
        if stamp-self.anchor_ns>self.horizon:
            self.counts["opportunity_window_expired"]+=1
            self._start(stamp,price)
            return
        delta=price-self.anchor
        if abs(delta)<self.move:
            return
        side=1 if delta>0 else -1
        self.counts["opportunities"]+=1
        self.counts["buy_opportunities" if side>0 else "sell_opportunities"]+=1
        match=self.matches.get(side)
        if match is not None and match<stamp:
            self.counts["covered_opportunities"]+=1
            lead=stamp-match
            self.lead_ns+=lead
            # Research timing buckets relative to the independent excursion
            # crossing, not a claim about its true onset or a live time gate.
            bucket = ("lead_under_10s" if lead<10*NS else
                      "lead_10_to_60s" if lead<=60*NS else
                      "lead_over_60s")
            self.counts[bucket]+=1
        else:
            self.counts["missed_opportunities"]+=1
        self._start(stamp,price)

    def report(self):
        c=self.counts
        resolved=c["target_first"]+c["stop_first"]
        covered=c["covered_opportunities"]
        total=c["opportunities"]
        return {"move_points":self.move,"horizon_seconds":self.horizon/NS,
                "counts":{k:c[k] for k in ("evaluations","confirmation_gate_evaluations","eligible",
                    "eligible_not_publication_ready","admitted","invalid_geometry","target_first","stop_first",
                    "path_censored","path_capacity_censored","path_horizon_unresolved","opportunities",
                    "buy_opportunities","sell_opportunities","covered_opportunities","missed_opportunities",
                    "opportunity_censored","opportunity_window_expired",
                    "lead_under_10s","lead_10_to_60s","lead_over_60s")},
                "resolved_first_touch_rate":c["target_first"]/resolved if resolved else None,
                "opportunity_coverage":covered/total if total else None,
                "mean_covered_lead_seconds":self.lead_ns/NS/covered if covered else None,
                "timing_reference":"receive-clock lead to independent excursion threshold, not true onset",
                "mean_resolved_mfe_points":self.mfe/resolved if resolved else None,
                "mean_resolved_mae_points":self.mae/resolved if resolved else None,
                "failed_gate_counts":dict(self.gates),"sole_failed_gate_counts":dict(self.only_gate),
                "definition":"non-overlapping fixed-anchor excursions; prior same-side alert within first half; receive-order first observed touch, no fills or cost model"}
