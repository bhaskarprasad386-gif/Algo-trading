"""Detached spot/futures, volume-weighted and OI context.

No market-data requests. All measurements are bounded-tape proxies, not
exchange VWAP, participant positioning, or proven predictive lead/lag.
No elapsed-time threshold; compare only already observed causal endpoints.
"""
from bisect import bisect_right
from math import isfinite
from statistics import median

from app.scanner.vptx_meta_shadow import MetaPolicy

CONTEXT = 64
LOCAL = 8


def number(x):
    return x if type(x) in (int,float) and isfinite(x) else None


def source_ns(row):
    x=row.get("timestamp_ns")
    return x if type(x) is int and x>0 else None


def provider(row):
    # Same provider epoch convention as the live worker. Missing or
    # unstructured identity must not become evidence of cross-market agreement.
    session=row.get("session")
    if not isinstance(session,str) or len(session.rsplit(":",3))!=4:
        return None
    return session.rsplit(":",3)[0] or None


def price_unit(rows):
    prices=[r["price"] for r in rows]
    moves=[abs(b-a) for a,b in zip(prices,prices[1:]) if a!=b]
    return max(.05,median(moves) if moves else 0,prices[-1]*.000005)


def spot_context(futures,spot):
    if len(futures)<LOCAL*2 or len(spot)<2:
        return {"quality":"UNAVAILABLE"}
    f=futures[-LOCAL*2:]
    epoch=provider(f[-1])
    if epoch is None:
        return {"quality":"UNKNOWN_PROVIDER"}
    if provider(spot[-1])!=epoch:
        return {"quality":"PROVIDER_MISMATCH"}
    # As-of match in exchange source time. Do not borrow a later spot
    # observation for an earlier futures endpoint, even within a frame.
    ss=[(source_ns(r),i,r) for i,r in enumerate(spot)
        if provider(r)==epoch and r.get("session")==spot[-1].get("session")
        and r.get("key")==spot[-1].get("key") and source_ns(r) is not None
        and number(r.get("price")) is not None and r["price"]>0]
    ss.sort(key=lambda x:(x[0],x[1]))
    keys=[s[0] for s in ss]
    ends=(f[0],f[LOCAL-1],f[-1])
    times=[source_ns(r) for r in ends]
    if any(t is None for t in times) or not times[0]<times[1]<times[2]:
        return {"quality":"UNAVAILABLE"}
    indexes=[bisect_right(keys,t)-1 for t in times]
    if indexes[0]<0 or not indexes[0]<indexes[1]<indexes[2]:
        return {"quality":"INSUFFICIENT_DISTINCT_SPOT_ENDPOINTS"}
    sp=[ss[i][2]["price"] for i in indexes]
    fp=[r["price"] for r in ends]
    unit=max(.05,price_unit(f))
    spot_unit=price_unit([s[2] for s in ss[indexes[0]:indexes[2]+1]])
    return {"quality":"ASOF_SNAPSHOT_CONTEXT",
            "futures_prior_units":(fp[1]-fp[0])/unit,
            "futures_recent_units":(fp[2]-fp[1])/unit,
            "spot_prior_units":(sp[1]-sp[0])/spot_unit,
            "spot_recent_units":(sp[2]-sp[1])/spot_unit,
            "basis_change":(fp[2]-sp[2])-(fp[0]-sp[0])}


def volume_context(rows,intervals):
    # LTP-weighted reported volume increments over a bounded tape. It is
    # not session VWAP: one snapshot can summarize many executed trades.
    if len(rows)<2 or len(intervals)!=len(rows)-1:
        return {"quality":"UNAVAILABLE"}
    volume=weighted=0.0
    known=0
    for r,t in zip(rows[1:],intervals):
        if t.get("volume_known") is not True:
            continue
        d=number(t.get("volume_delta"))
        p=number(r.get("price"))
        if d is None or d<0 or p is None or p<=0:
            continue
        known+=1
        volume+=d
        weighted+=p*d
    coverage=known/len(intervals)
    if volume<=0 or coverage<.8:
        return {"quality":"PARTIAL_VOLUME","interval_coverage":coverage}
    vwap=weighted/volume
    return {"quality":"BOUNDED_LTP_VOLUME_PROXY","vwap_proxy":vwap,
            "deviation_units":(rows[-1]["price"]-vwap)/price_unit(rows),
            "interval_coverage":coverage,"volume":volume}


def oi_context(rows):
    # OI snapshots are sparse. Unchanged values do not imply zero new
    # positioning; use the last observed distinct OI change and its price.
    values=[]
    for r in rows:
        oi=number(r.get("oi"))
        if oi is None or oi<=0:
            continue
        if not values or oi!=values[-1][0]:
            values.append((oi,r["price"]))
    if len(values)<2:
        return {"quality":"NO_OBSERVED_OI_CHANGE"}
    previous,current=values[-2:]
    change=current[0]-previous[0]
    price_change=current[1]-previous[1]
    state=("LONG_BUILDUP_PROXY" if price_change>0 and change>0 else
           "SHORT_COVERING_PROXY" if price_change>0 and change<0 else
           "SHORT_BUILDUP_PROXY" if price_change<0 and change>0 else
           "LONG_UNWINDING_PROXY" if price_change<0 and change<0 else
           "AMBIGUOUS")
    return {"quality":"LAST_OBSERVED_OI_CHANGE_PROXY","state":state,
            "oi_change":change,"price_change":price_change}


def contexts(futures,spot,intervals):
    rows=list(futures)[-CONTEXT:]
    if len(rows)<2:
        return {}
    ticks=list(intervals)[-(len(rows)-1):]
    cross=spot_context(rows,list(spot)[-180:])
    volume=volume_context(rows,ticks)
    oi=oi_context(rows)
    out={}
    for direction,side in (("BUY",1),("SELL",-1)):
        if cross["quality"]!="ASOF_SNAPSHOT_CONTEXT":
            relation="UNKNOWN"
        else:
            f=side*cross["futures_recent_units"]
            s=side*cross["spot_recent_units"]
            relation=("AGREEMENT" if f>0 and s>0 else
                      "SPOT_ADVERSE" if f>0 and s<=-1 else
                      "FUTURES_FIRST_CANDIDATE" if f>0 else
                      "SPOT_FIRST_CANDIDATE" if s>0 else "NEUTRAL")
        # No causal lead/lag claim from endpoint changes alone.
        deviation=volume.get("deviation_units")
        location=("BELOW_PROXY" if deviation is not None and deviation<=-1 else
                  "ABOVE_PROXY" if deviation is not None and deviation>=1 else
                  "NEAR_PROXY" if deviation is not None else "UNKNOWN")
        out[direction]={"cross":cross,"relation":relation,"volume":volume,
                        "location":location,"oi":oi,"oi_state":oi.get("state","UNKNOWN")}
    return out


class ContextPolicy(MetaPolicy):
    """Ablation of explicit cross-market contradiction only.

    VWAP and OI are reporting strata, not mandatory gates. Missing spot
    evidence is never a veto. Compare this variant against unchanged Meta.
    """
    name="META_CROSS_MARKET"
    episode_key="context_emitted"

    def gate(self,symbol,direction,evidence):
        if not super().gate(symbol,direction,evidence):
            return False
        context=evidence.get("market_context") or {}
        relation=context.get("relation","UNKNOWN")
        self.counts[symbol][direction+":CROSS_"+relation]+=1
        if relation=="SPOT_ADVERSE":
            self.counts[symbol][direction+":CROSS_CONTRADICTION_VETO"]+=1
            return False
        return True
