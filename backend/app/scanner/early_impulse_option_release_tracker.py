"""Bounded causal research diagnostics. Never an entry or age gate."""
from math import isfinite
from statistics import mean
from .early_impulse_structure import source_day

NS=1_000_000_000
FLOORS={"NIFTY":10.,"BANKNIFTY":20.}
HORIZON_NS=180*NS

class OptionReleaseTracker:
    """Compare comparable breadth frames; measure options-to-futures response.

    Time is receive-clock observation order. Source clocks independently
    fence historical frames. A sampled release is not true market onset.
    No timer, I/O, orders, or live alert authority.
    """
    def __init__(self,underlying):
        self.floor=FLOORS[underlying]
        self.reset()

    def reset(self):
        self.previous=None
        self.future=None
        self.pending=None
        self.migration={"state":"UNAVAILABLE"}
        self.counts={"matched":0,"opposite":0,"unresolved":0,"replaced":0}
        self.last_response=None
        self.last_sample_ns=0
        self.sampled=0
        self.episode_side=None

    def observe_breadth(self,report,received):
        if type(received) is not int or received<=self.last_sample_ns:
            return
        self.last_sample_ns=received
        self.sampled+=1
        if report.get("state")!="DIRECTIONAL":
            self.previous=None
            self.episode_side=None
            self.migration={"state":"UNAVAILABLE"}
            return
        interval=report.get("common_source_interval")
        side=report.get("direction")
        if (not isinstance(interval,list) or len(interval)!=2
                or any(type(x) is not int or not 0<x<10**19 for x in interval)
                or interval[0]>=interval[1] or side not in ("BUY","SELL")):
            return
        coverage=tuple(sorted(report["buy_strikes"]+report["sell_strikes"]+report["neutral_strikes"]))
        active=tuple(report["buy_strikes"] if side=="BUY" else report["sell_strikes"])
        if not active:
            return
        current=(interval[0],interval[1],side,coverage,mean(active))
        prior=self.previous
        self.previous=current
        self.migration={"state":"BASELINE","participation_centroid":current[4]}
        if (prior and current[0]>=prior[1] and side==prior[2] and coverage==prior[3]
                and source_day(current[1])==source_day(prior[1])):
            shift=current[4]-prior[4]
            self.migration={"state":"COMPARABLE","participation_centroid":current[4],
                            "centroid_shift_points":shift,
                            "directional_shift_points":shift if side=="BUY" else -shift,
                            "coverage_strikes":len(coverage)}
        elif prior and current[0]<prior[1]:
            # Polling the same source evidence must not manufacture migration.
            self.previous=prior
            self.migration={"state":"NO_NEW_SOURCE_FRAME"}
            return
        f=self.future
        if (f is None or f[0]>=received or not current[0]<=f[1]<=current[1]
                or source_day(f[1])!=source_day(current[1]) or self.episode_side==side):
            return
        if self.pending is not None:
            if self.pending[0]==side:
                return
            self.counts["replaced"]+=1
        self.pending=(side,received,current[1],f[2])
        self.episode_side=side

    def observe_future(self,record):
        ns,source,price=(record.received_at_monotonic_ns,record.exchange_timestamp_ns,record.ltp)
        if (type(ns) is not int or ns<=0 or type(source) is not int or not 0<source<10**19
                or type(price) not in (int,float) or not isfinite(price) or price<=0):
            return
        old=self.future
        if old and (ns<=old[0] or source<=old[1]):
            return
        if old and source_day(source)!=source_day(old[1]):
            self.reset()
        self.future=(ns,source,price)
        if self.pending is None:
            return
        side,seen,option_source,anchor=self.pending
        if ns<=seen or source<=option_source:
            return
        move=(price-anchor)*(1 if side=="BUY" else -1)
        if ns-seen>HORIZON_NS:
            outcome="unresolved"
        elif move>=self.floor:
            outcome="matched"
        elif move<=-self.floor:
            outcome="opposite"
        else:
            return
        self.counts[outcome]+=1
        self.last_response={"outcome":outcome,"direction":side,
                            "elapsed_seconds":(ns-seen)/NS,"directional_points":move}
        self.pending=None

    def snapshot(self):
        return {"live_alert_authority":False,"sampled_frames":self.sampled,
                "migration":dict(self.migration),"options_to_futures":dict(self.counts),
                "last_response":dict(self.last_response) if self.last_response else None,
                "pending":self.pending is not None,
                "response_threshold_points":self.floor,"research_horizon_seconds":180,
                "sampling":"at most one breadth evaluation per receive-clock second on option events",
                "clock":"OBSERVED_RECEIVE_ORDER_NOT_TRUE_MOVE_ONSET"}
