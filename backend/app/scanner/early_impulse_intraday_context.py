"""Bounded observed intraday context. Diagnostic only; no broker I/O.

Futures volume increments weighted by last observed price are a VWAP proxy,
not exchange execution VWAP. Spot minute bars represent observed quotes only.
"""
from collections import deque
from math import isfinite, sqrt
from statistics import mean, pstdev
from .early_impulse_structure import source_day

MINUTE_NS=60_000_000_000
IST_MINUTES=330
OPEN=9*60+15
CLOSE=15*60+30
OPENING_END=OPEN+15

def positive(x):
    return type(x) in (int,float) and isfinite(x) and x>0

class IntradayContext:
    def __init__(self):
        self.session=None
        self.reset()

    def reset(self):
        self.session=None
        self.last={}
        self.closed=deque(maxlen=21)
        self.bar=None
        self.opening={}
        self.pv=0.
        self.volume=0
        self.previous_volume=None
        self.future_price=None
        self.volume_segments=0
        self.first_future_minute=None

    def observe(self,role,record):
        source,received,price=(record.exchange_timestamp_ns,record.received_at_monotonic_ns,record.ltp)
        if (role not in ("spot","future") or type(source) is not int or not 0<source<10**19
                or type(received) is not int or received<=0 or not positive(price)):
            return
        minute=source//MINUTE_NS
        local=(minute+IST_MINUTES)%1440
        if not OPEN<=local<CLOSE:
            return
        day=source_day(source)
        if self.session is not None and day<self.session:
            return
        if day!=self.session:
            self.reset()
            self.session=day
        prior=self.last.get(role)
        if prior and (received<=prior[0] or source<prior[1]):
            return
        self.last[role]=(received,source)
        if role=="future":
            if self.first_future_minute is None:
                self.first_future_minute=local
            self.future_price=price
            volume=record.volume
            if type(volume) is not int or volume<0:
                self.previous_volume=None
                return
            old=self.previous_volume
            self.previous_volume=volume
            if old is None or volume<old:
                self.volume_segments+=1
                return
            delta=volume-old
            self.pv+=price*delta
            self.volume+=delta
            return
        if self.bar is None or minute>self.bar[0]:
            if self.bar is not None:
                self.closed.append(tuple(self.bar))
            self.bar=[minute,price,price,price,price]
        else:
            self.bar[2]=max(self.bar[2],price)
            self.bar[3]=min(self.bar[3],price)
            self.bar[4]=price
        if OPEN<=local<OPENING_END:
            high,low=self.opening.get(local,(price,price))
            self.opening[local]=(max(high,price),min(low,price))

    @staticmethod
    def _bands(rows):
        closes=[r[4] for r in rows]
        center=mean(closes)
        spread=2*pstdev(closes)
        return {"middle":center,"upper":center+spread,"lower":center-spread,
                "width_points":2*spread,"width_fraction":2*spread/center}

    def snapshot(self,wall_ns):
        out={"state":"UNAVAILABLE","live_alert_authority":False,
             "session":self.session,"futures_vwap_proxy":None,
             "bollinger":None,"opening_range":None,"observed_closed_minutes":0}
        if type(wall_ns) is not int or not 0<wall_ns<10**19 or source_day(wall_ns)!=self.session:
            return out
        out["state"]="OBSERVED"
        out["observed_closed_minutes"]=len(self.closed)
        if self.volume>0:
            vwap=self.pv/self.volume
            out["futures_vwap_proxy"]={"value":vwap,"observed_volume_increment":self.volume,
                "price_minus_vwap":self.future_price-vwap,
                "volume_segments":self.volume_segments,
                "first_observed_local_minute":self.first_future_minute,
                "scope":"OBSERVED_VOLUME_WEIGHTED_LAST_PRICE_NOT_EXCHANGE_VWAP"}
        # Require 21 consecutive *completed* observed minute bars. No filling
        # missing minutes and no partial current candle in the bands.
        bars=tuple(self.closed)
        if len(bars)==21 and all(b[0]==a[0]+1 for a,b in zip(bars,bars[1:])):
            prev,cur=self._bands(bars[:-1]),self._bands(bars[1:])
            cur["previous_width_points"]=prev["width_points"]
            cur["expanding"]=cur["width_points"]>prev["width_points"]
            cur["last_completed_minute"]=bars[-1][0]
            out["bollinger"]=cur
        if (self.bar is not None and (self.bar[0]+IST_MINUTES)%1440>=OPENING_END
                and set(self.opening)==set(range(OPEN,OPENING_END))):
            out["opening_range"]={"high":max(x[0] for x in self.opening.values()),
                                  "low":min(x[1] for x in self.opening.values()),
                                  "observed_minutes":15,"scope":"OBSERVED_OPENING_RANGE"}
        if bars:
            recent=bars[-5:]
            if len(recent)==5 and all(b[0]==a[0]+1 for a,b in zip(recent,recent[1:])):
                out["recent_swing_range"]={"high":max(r[2] for r in recent),
                                          "low":min(r[3] for r in recent),"closed_minutes":5}
        return out
