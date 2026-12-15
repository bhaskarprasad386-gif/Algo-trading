"""Optional previous-day level context on sampled forward spot observations.

No network, clock expiry, tick filtering, futures/spot price mixing or signal
generation. A sample is the latest spot visible after a worker cycle; this
does not reconstruct all intracycle moves or establish the official open.
"""
from math import isfinite

LEVELS = ("previous_high","previous_low","previous_close")
NEAR_FRACTION = .01


class LevelTracker:
    def __init__(self):
        self.previous = None
        self.extreme = None
        self.rejected = False

    def observe(self, price, level, side, band):
        # side +1: downside breach; side -1: upside breach.
        distance = side*(price-level)
        old = self.previous
        self.previous = distance
        if old is None:
            self.extreme = None
            self.rejected = False
            return "OUTSIDE_AT_ATTACH" if distance<0 else "INSIDE"
        if distance<0:
            if old>=0:
                self.extreme = distance
                self.rejected = False
                return "BREACH_OBSERVED"
            if self.extreme is None:
                return "OUTSIDE_UNVERIFIED_BREACH"
            if distance<self.extreme:
                self.extreme = distance
                return "BREACH_EXTENDING"
            if distance>old and distance-self.extreme>=band:
                return "EARLY_REJECTION_CANDIDATE"
            return "BREACH_ACTIVE"
        if old<0:
            witnessed = self.extreme is not None
            self.extreme = None
            self.rejected = witnessed
            return "RECLAIM_OBSERVED" if witnessed else "RETURN_FROM_UNVERIFIED_BREACH"
        if self.rejected:
            if distance>band:
                self.rejected = False
            else:
                return "NEAR_RECLAIM"
        return "NEAR_LEVEL" if distance<=band else "INSIDE"


class DailyRejection:
    """Four fixed state cells per symbol. No history array or polling loop."""
    def __init__(self):
        self.symbols={}

    def reset(self,symbol):
        self.symbols.pop(symbol,None)

    def observe(self,symbol,view,spot,*,generation=None,continuous=True):
        if (view.get("quality")!="PREVIOUS_SESSION_SPOT_CONTEXT" or
                not isinstance(spot,dict) or not continuous):
            self.reset(symbol)
            return {"quality":"UNAVAILABLE"}
        price=spot.get("price")
        stamp=spot.get("canonical_ns") or spot.get("timestamp_ns")
        identity=(stamp,spot.get("received_ns") or 0,spot.get("sequence") or 0)
        if (type(price) not in (int,float) or not isfinite(price) or price<=0 or
                any(type(x) is not int for x in identity) or not stamp or
                not spot.get("key") or not spot.get("session")):
            self.reset(symbol)
            return {"quality":"UNVERIFIED_SPOT_IDENTITY"}
        epoch=(generation,spot["key"],spot["session"],view["previous_session"],
               *(view[k] for k in LEVELS))
        state=self.symbols.get(symbol)
        if state is None or state["epoch"]!=epoch:
            state={"epoch":epoch,"identity":None,"trackers":[LevelTracker() for _ in range(4)],
                   "last_view":None}
            self.symbols[symbol]=state
        if state["identity"] is not None and identity<=state["identity"]:
            # Revisions still contribute to the existing scanner. Only this
            # forward-only diagnostic refuses to manufacture a past crossing.
            return dict(state["last_view"])
        band=max(.05,view["previous_range"]*NEAR_FRACTION)
        checks=(("pdl",view["previous_low"],1),("pdh",view["previous_high"],-1),
                ("previous_close_buy",view["previous_close"],1),
                ("previous_close_sell",view["previous_close"],-1))
        result={"quality":"SAMPLED_SPOT_CONTEXT","opening_gap":"UNKNOWN_NO_OFFICIAL_OPEN",
                "rejection_band_points":band}
        for tracker,(name,level,side) in zip(state["trackers"],checks):
            result[name]=tracker.observe(price,level,side,band)
        state["identity"]=identity
        state["last_view"]=result
        return dict(result)
