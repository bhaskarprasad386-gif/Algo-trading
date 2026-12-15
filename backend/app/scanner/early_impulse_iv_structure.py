"""Broker-native IV skew diagnostics, without signal authority or new I/O."""
from math import isfinite
from statistics import median
from .early_impulse_structure import source_day

def native_iv_structure(values, identities, *, underlying, expiry, atm, wall_ns):
    out={"state":"UNAVAILABLE","source":"ANGEL_ONE_OPTION_GREEKS",
         "clock":"LOCAL_REST_RESPONSE_CAPTURE_NOT_EXCHANGE_TIME","live_alert_authority":False,
         "valid_pairs":0,"skew_change_points_median":None,"atm_skew_change_points":None}
    if not isinstance(values,(tuple,list)) or len(values)>26 or not identities:
        return out
    expected={(i[3],i[4],i[5],i[6],i[0].rsplit(":",1)[-1])
              for i in identities if i[2]=="option"}
    pairs={}
    capture=None
    def finite(x):
        return type(x) in (int,float) and isfinite(x)
    for value in values:
        identity=(value.underlying,value.expiry,value.strike,value.option_type,value.token)
        if identity not in expected or value.underlying!=underlying or value.expiry!=expiry:
            continue
        ns=value.captured_at_ns
        if (value.source!="ANGEL_ONE" or type(ns) is not int or not 0<ns<=wall_ns<10**19
                or source_day(ns)!=source_day(wall_ns)
                or not finite(value.value) or not 0<value.value<=5):
            continue
        if capture is not None and capture!=ns:
            return dict(out,state="MIXED_CAPTURE")
        capture=ns
        legs=pairs.setdefault(value.strike,{})
        if value.option_type in legs:
            return dict(out,state="AMBIGUOUS_CAPTURE")
        legs[value.option_type]=value
    skews,changes=[],[]
    atm_change=None
    for strike,legs in sorted(pairs.items()):
        if set(legs)!={"CE","PE"}:
            continue
        ce,pe=legs["CE"],legs["PE"]
        skews.append((ce.value-pe.value)*100)
        # These changes use the cache's rounded interval metadata, not an
        # independently verified exact prior REST receipt. Diagnostic only.
        if (finite(ce.change_points) and finite(pe.change_points)
                and finite(ce.interval_seconds) and ce.interval_seconds>0
                and ce.interval_seconds==pe.interval_seconds
                and source_day(capture-round(ce.interval_seconds*1e9))==source_day(capture)):
            change=ce.change_points-pe.change_points
            changes.append(change)
            if strike==atm:
                atm_change=change
    out.update(valid_pairs=len(skews),change_pairs=len(changes),
               captured_at_ns=capture,
               capture_age_seconds=(wall_ns-capture)/1e9 if capture is not None else None,
               skew_points_median=median(skews) if skews else None,
               skew_change_points_median=median(changes) if changes else None,
               atm_skew_change_points=atm_change,
               state="OBSERVED" if skews else "UNAVAILABLE")
    return out
