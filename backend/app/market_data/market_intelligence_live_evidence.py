"""Causal native-IV corroboration and previous-session price-reference lifecycle.

These are secondary evidence, not a new strategy or source of actual trade
aggression. Provisional expiry safeguards fail closed rather than estimate
theta or gamma from missing data.
"""
from datetime import date
from math import isfinite

NANO=1_000_000_000


def _number(value):
    return type(value) in (int,float) and isfinite(value) and value>0


def _identity(row):
    return (row.token,row.underlying,row.expiry,row.strike,row.option_type)


def native_pair_evidence(call,put,previous_call,previous_put,*,now_ns,session_day,
                         direction,max_age_ns=60*NANO,max_interval_ns=120*NANO):
    def valid(row):
        return (row is not None and row.iv_input=="BROKER_NATIVE"
                and row.iv_source=="ANGEL_ONE" and _number(row.iv)
                and type(row.iv_timestamp_ns) is int
                and type(row.source_timestamp_ns) is int
                and type(row.sampled_at_ns) is int
                and 0<row.iv_timestamp_ns<=row.sampled_at_ns<=now_ns
                and 0<row.source_timestamp_ns<=row.sampled_at_ns
                and _number(row.bid) and _number(row.ask) and row.bid<=row.ask
                and (row.ask-row.bid)/((row.ask+row.bid)/2)<=.05)
    if not all(valid(r) for r in (call,put)):
        return {"status":"UNVERIFIED_NATIVE_PAIR"}
    if (call.option_type!="CE" or put.option_type!="PE" or call.token==put.token
            or _identity(call)[1:4]!=_identity(put)[1:4]
            or now_ns-min(call.iv_timestamp_ns,put.iv_timestamp_ns)>max_age_ns
            or abs(call.iv_timestamp_ns-put.iv_timestamp_ns)>max_age_ns
            or abs(call.source_timestamp_ns-put.source_timestamp_ns)>2*NANO):
        return {"status":"STALE_OR_MISMATCHED_NATIVE_PAIR"}
    try:
        dte=(date.fromisoformat(call.expiry)-session_day).days
    except (ValueError,TypeError):
        return {"status":"EXPIRY_UNKNOWN"}
    if dte<0:
        return {"status":"EXPIRED"}
    result={"status":"ALIGNED_NATIVE_PAIR","dte":dte,"legs":[
        {"token":r.token,"strike":r.strike,"side":r.option_type,
         "quote_ns":r.source_timestamp_ns,"iv_ns":r.iv_timestamp_ns,"iv":r.iv,
         "bid":r.bid,"ask":r.ask} for r in (call,put)]}
    if (not all(valid(r) for r in (previous_call,previous_put))
            or _identity(previous_call)!=_identity(call) or _identity(previous_put)!=_identity(put)):
        return dict(result,status=("EXPIRY_DECAY_BASELINE_UNAVAILABLE" if dte<=1 else "ALIGNED_NATIVE_PAIR"),
                    change_status="NATIVE_CHANGE_BASELINE_UNAVAILABLE")
    prior=(previous_call,previous_put)
    current=(call,put)
    if (any(not 0<c.iv_timestamp_ns-p.iv_timestamp_ns<=max_interval_ns
            or not 0<c.source_timestamp_ns-p.source_timestamp_ns<=max_interval_ns
            for c,p in zip(current,prior))
            or abs(previous_call.source_timestamp_ns-previous_put.source_timestamp_ns)>2*NANO):
        return dict(result,status=("EXPIRY_DECAY_BASELINE_UNALIGNED" if dte<=1 else "ALIGNED_NATIVE_PAIR"),
                    change_status="NATIVE_CHANGE_BASELINE_UNALIGNED")
    i=0 if direction=="BUY" else 1
    ce_iv_delta = call.iv-previous_call.iv
    pe_iv_delta = put.iv-previous_put.iv
    result.update(change_status="ALIGNED_NATIVE_CHANGE",ce_iv_delta=ce_iv_delta,pe_iv_delta=pe_iv_delta,
                  greek_quality="UNAVAILABLE_NOT_INFERRED")
    # Without verified Greeks, only executable premium/IV evidence qualifies;
    # regular sessions keep their independent native strategy authority.
    if dte>1:
        return result
    # Executable improvement and non-compressing straddle; not a Greek model.
    # Existing independent futures direction and quote micro gate still apply.
    elapsed=max(c.source_timestamp_ns for c in current)-max(p.source_timestamp_ns for p in prior)
    change=sum((c.bid+c.ask-p.bid-p.ask)/2 for c,p in zip(current,prior))
    iv_delta=current[i].iv-prior[i].iv
    target_gain=current[i].bid-prior[i].ask
    return dict(result,status=("ALIGNED_NATIVE_PAIR" if target_gain>0 and change>=0 and iv_delta>=0
                               else "EXPIRY_DECAY_UNCONFIRMED"),
                elapsed_ns=elapsed,straddle_mid_delta=change,straddle_mid_change_per_minute=change*60*NANO/elapsed,
                target_executable_gain=target_gain,
                target_iv_delta=iv_delta,expiry_policy="CONSERVATIVE_NOT_GREEKS_MODEL")


class PreviousPriceZoneTracker:
    """One exact previous-session futures contract; closed-candle reactions only."""
    def __init__(self,context):
        self.levels={}
        if context is None:
            return
        for name,price,side in (("PDH",context.high,"RESISTANCE"),
                                ("PDL",context.low,"SUPPORT"),
                                ("VWAP_PROXY",context.vwap_proxy,"NEUTRAL")):
            if _number(price):
                self.add_zone(name,price,price,side,
                    "PREVIOUS_SESSION_OBSERVED_PRICE_NOT_PRICE_LEVEL_OI","VALIDATED")

    def add_zone(self,name,low,high,side,provenance,state="CANDIDATE", *, source_ns=0, delta=None):
        self.levels[name]={"name":name,"level":(low+high)/2,"low":low,"high":high,"side":side,
            "state":state,"tests":0,"last_end_ns":0,"first_outside_ns":None,"outside_volume":0,
            "provenance":provenance,"source_ns":source_ns,"packet_oi_delta":delta}

    def add_packet_zone(self, *, name, low, high, side, source_ns, delta):
        # Bounded candidates. Never count reactions from before the packet.
        # Keep the strongest recent verified zones where possible.
        if len(self.levels) >= 12:
            victim = min(self.levels, key=lambda k: (
                self.levels[k]["state"] in {"VALIDATED","HELD"}, self.levels[k]["source_ns"]))
            self.levels.pop(victim)
        self.add_zone(name,low,high,side,
                      "BROKER_PACKET_DELTA_PRICE_ASSOCIATION_NOT_PRICE_LEVEL_OI",
                      source_ns=source_ns,delta=delta)

    def observe(self,candles, *, flow_by_end=None):
        for candle in candles:
            if candle.quality!="CONTINUOUS" or not _number(candle.close):
                continue
            for z in self.levels.values():
                if (candle.end_ns<=z["last_end_ns"] or candle.start_ns<z["source_ns"]
                        or z["state"]=="INVALIDATED"):
                    continue
                if z["last_end_ns"] and candle.end_ns-z["last_end_ns"]>60*NANO:
                    z["first_outside_ns"]=None
                    z["outside_volume"]=0
                z["last_end_ns"]=candle.end_ns
                p=z["level"]; tolerance=p*.00015
                tested=candle.low<=z["high"]+tolerance and candle.high>=z["low"]-tolerance
                if tested:
                    z["tests"]+=1
                side=z["side"]
                if side=="NEUTRAL":
                    if tested:
                        z["state"]="TESTED"
                    continue
                sign=1 if side=="RESISTANCE" else -1
                boundary=z["high"] if sign==1 else z["low"]
                outside=sign*(candle.close-boundary)>tolerance
                volume=candle.traded_volume
                flow = flow_by_end.get(candle.end_ns) if flow_by_end is not None else None
                # Production uses contemporaneous book-imbalance corroboration;
                # absent flow cannot validate a directional hold or break.
                outside_flow = flow_by_end is None or (flow is not None and sign*flow>=.10)
                hold_flow = flow_by_end is None or (flow is not None and sign*flow<=-.10)
                if outside and type(volume) is int and volume>0 and outside_flow:
                    if z["first_outside_ns"] is None:
                        z["first_outside_ns"]=candle.end_ns
                    z["outside_volume"]+=volume
                    if candle.end_ns-z["first_outside_ns"]>=60*NANO and z["outside_volume"]>0:
                        z["state"]="INVALIDATED"
                    else:
                        z["state"]="TESTED"
                else:
                    z["first_outside_ns"]=None
                    z["outside_volume"]=0
                    if tested:
                        held = (sign*(candle.close-(z["low"] if sign==1 else z["high"]))<-tolerance
                                and type(volume) is int and volume>0 and hold_flow)
                        z["state"] = ("VALIDATED" if held and z["state"]=="CANDIDATE"
                                      else "HELD" if held else "TESTED")
        return tuple(dict(z) for z in self.levels.values())
