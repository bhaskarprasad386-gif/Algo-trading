"""Bounded research-only multi-strike option corroboration.

No subscriptions, no clock-age cutoff, no signal authority. The caller must
supply active canonical identities and validated rows from the same generation.
"""
from math import isfinite
from statistics import median
from .early_impulse_option_record import paired_premium_shift, valid_premium_interval

WINDOWS = {"NIFTY": ("WEEKLY", 6, 50), "BANKNIFTY": ("MONTHLY", 5, 100)}

def positive(value):
    return type(value) in (int, float) and isfinite(value) and value > 0

def option_breadth(rows, *, underlying, atm, expiry, session, epoch, generation):
    """Report distinct strikes with simultaneous premium-release proxies.

    The entire set of contributing intervals must share a source interval;
    disjoint historical releases cannot be added up as current breadth.
    Each strike gets at most one observation, not one vote per callback.
    """
    out = {"state":"UNAVAILABLE","direction":None,"valid_pairs":0,
           "buy_strikes":[],"sell_strikes":[],"neutral_strikes":[],
           "synthetic_forward_change_proxy_median":None}
    if (underlying not in WINDOWS or not positive(atm) or not expiry or not session
            or type(epoch) is not int or epoch < 0 or type(generation) is not int
            or generation <= 0 or not isinstance(rows,(list,tuple))):
        return out
    family, width, step = WINDOWS[underlying]
    if len(rows)>2*(2*width+1):
        return dict(out,state="WINDOW_CAPACITY_EXCEEDED")
    allowed={atm+i*step for i in range(-width,width+1)}
    pairs, ambiguous, keys = {}, set(), set()
    for row in rows:
        if not isinstance(row,dict):
            continue
        strike,side,key = row.get("strike"),row.get("option_type"),row.get("key")
        if (not positive(strike) or strike not in allowed or side not in ("CE","PE")
                or row.get("underlying")!=underlying or row.get("expiry")!=expiry
                or row.get("expiry_type")!=family or row.get("feed_epoch")!=epoch
                or row.get("consumer_generation")!=generation
                or not isinstance(key,str) or not key):
            continue
        if key in keys or side in pairs.get(strike,{}):
            # Duplicate identity is an ambiguous input, not another vote.
            return dict(out,state="AMBIGUOUS_WINDOW")
        keys.add(key)
        leg=pairs.setdefault(strike,{})
        leg[side]=row
        if (not valid_premium_interval(row) or
                (row["ask"]-row["bid"])/((row["ask"]+row["bid"])/2)>.01):
            ambiguous.add(strike)
    start,end=None,None
    shifts=[]
    for strike, pair in sorted(pairs.items()):
        if strike in ambiguous or set(pair)!={"CE","PE"}:
            continue
        shift=paired_premium_shift(pair,session)
        if shift["state"]=="UNAVAILABLE":
            continue
        low=max(row["premium_interval"]["source_ns"] for row in pair.values())
        high=min(row["exchange_timestamp_ns"] for row in pair.values())
        start=low if start is None else max(start,low)
        end=high if end is None else min(end,high)
        shifts.append((strike,shift))
    out["valid_pairs"]=len(shifts)
    out["expected_pairs"]=2*width+1
    if not shifts:
        return out
    if start>=end:
        return dict(out,state="NON_OVERLAPPING_INTERVALS")
    changes=[]
    for strike,shift in shifts:
        direction=shift["direction"]
        out[{"BUY":"buy_strikes","SELL":"sell_strikes",None:"neutral_strikes"}[direction]].append(strike)
        changes.append(shift["synthetic_forward_change_proxy"])
    out["synthetic_forward_change_proxy_median"]=median(changes)
    out["common_source_interval"]=[start,end]
    buys,sells=out["buy_strikes"],out["sell_strikes"]
    # Minimum independent participation: ATM and at least two other strikes.
    # One opposing release makes this conservative research label mixed.
    # Missing rows are not evidence of agreement or of no opposing demand.
    if buys and sells:
        out["state"]="MIXED"
    elif len(buys)>=3 and atm in buys:
        out.update(state="DIRECTIONAL",direction="BUY")
    elif len(sells)>=3 and atm in sells:
        out.update(state="DIRECTIONAL",direction="SELL")
    else:
        out["state"]="INSUFFICIENT_PARTICIPATION"
    return out
