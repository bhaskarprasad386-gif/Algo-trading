"""Detached cross-event episode exclusivity study, not a position manager."""
from collections import Counter
from math import isfinite
from app.scanner.vptx_live_advanced import source_day


class EpisodeGate:
    """At most one unresolved structural risk episode per symbol.

    Price reaching the frozen stop or 1R favorable boundary closes an
    episode. Neither another pattern's score nor an elapsed observation/time
    limit closes it. Do not reopen on the same boundary observation.
    All suppressed transitions remain in the upstream event-level report.
    """
    def __init__(self):
        self.active={}
        self.last={}
        self.counts=Counter()

    def reset(self,symbol,reason):
        if self.active.pop(symbol,None) is not None:
            self.counts["closed_uncertain"]+=1
            self.counts["reset:"+reason]+=1
        self.last.pop(symbol,None)

    def observe(self,symbol,event_key,stamp,price,selected,uncertain=None):
        self.counts["observations"]+=1
        self.counts["event_selected"]+=int(selected is not None)
        def suppress(reason):
            if selected is not None:
                self.counts["suppressed"]+=1
                self.counts[reason]+=1
            return None
        prior=self.last.get(symbol)
        if uncertain or not isfinite(price) or price<=0:
            self.reset(symbol,uncertain or "INVALID_PRICE")
            return suppress("uncertain_entry")
        if prior and event_key==prior[0]:
            return suppress("duplicate_event")
        if prior and stamp<prior[1]:
            self.reset(symbol,"SOURCE_CLOCK_REGRESSION")
            return suppress("uncertain_entry")
        if prior and source_day(stamp)!=source_day(prior[1]):
            self.reset(symbol,"SOURCE_DAY_CHANGED")
        self.last[symbol]=(event_key,stamp)
        old=self.active.get(symbol)
        if old:
            change=old["side"]*(price-old["entry"])
            if change<=-old["risk"] or change>=old["risk"]:
                self.active.pop(symbol)
                self.counts["closed_stop" if change<=-old["risk"] else "closed_1r"]+=1
                return suppress("boundary_event")
            if selected:
                return suppress("same_direction_overlap" if selected["direction"]==old["direction"]
                                else "opposite_direction_overlap")
            return None
        if selected is None:
            return None
        side=1 if selected["direction"]=="BUY" else -1
        risk=side*(price-selected["invalidation_price"])
        if risk<=0 or not isfinite(risk) or selected["reference_price"]!=price:
            return suppress("invalid_geometry")
        self.active[symbol]={"side":side,"direction":selected["direction"],
                             "entry":price,"risk":risk}
        self.counts["admitted"]+=1
        self.counts["admitted_"+selected["direction"]]+=1
        self.counts["peak_active_symbols"]=max(self.counts["peak_active_symbols"],len(self.active))
        return {**selected,"route":"STRUCTURAL_EPISODE_RESEARCH",
                "event_arbitration_route":selected["route"]}

    def report(self):
        c=self.counts
        if c["event_selected"]!=c["admitted"]+c["suppressed"]:
            raise ValueError("episode selection accounting mismatch")
        if c["admitted"]!=c["closed_stop"]+c["closed_1r"]+c["closed_uncertain"]+len(self.active):
            raise ValueError("episode closure accounting mismatch")
        return {**dict(c),"admitted":c["admitted"],"suppressed":c["suppressed"],
                "event_selected":c["event_selected"],"open_at_end":len(self.active),
                "closure_rule":"frozen stop or 1R price boundary, or uncertainty reset",
                "same_boundary_event_reentry":False,"elapsed_time_expiry":False}
