"""Constant-size historical geometry for advisory strategy evidence.

No threshold, score boost, veto, probability, order or notification decision.
Only validated NSE index context against same-session index spot is accepted.
"""
from math import isfinite

from app.scanner.vptx_daily_research import label as rejection_label


def finite(value):
    return type(value) in (int,float) and isfinite(value)


def geometry(view):
    if not isinstance(view,dict) or view.get("quality")!="PREVIOUS_SESSION_SPOT_CONTEXT":
        return {"quality":"UNAVAILABLE"}
    try:
        low,high,close,op=(view[k] for k in
                           ("previous_low","previous_high","previous_close","previous_open"))
        spot=close+view["close_deviation"]
        width=high-low
        if not all(finite(x) and x>0 for x in (low,high,close,op,spot)) or width<=0:
            return {"quality":"UNAVAILABLE"}
        def side(sign):
            # Signed distance: negative means price already crossed the level.
            support,resistance=(low,high) if sign==1 else (high,low)
            return {"toward_prior_high_low_r":sign*(resistance-spot)/width,
                    "from_opposite_prior_level_r":sign*(spot-support)/width,
                    "prior_close_displacement_r":sign*(spot-close)/width,
                    "prior_candle_body_r":sign*(close-op)/width}
        out={"quality":"OBSERVED_SPOT_GEOMETRY","previous_session":view["previous_session"],
             "advisory_only":True,"zone":"ABOVE_PDH" if spot>high else "BELOW_PDL" if spot<low else "INSIDE_PRIOR_RANGE",
             "bullish":side(1),"bearish":side(-1)}
        month=view.get("month_context")
        if isinstance(month,dict) and month.get("coverage")=="OBSERVED_SESSIONS_ONLY":
            mh,ml,avg=(month[k] for k in ("high","low","mean_daily_range"))
            if all(finite(x) and x>0 for x in (mh,ml,avg)) and mh>ml:
                out["month"]={"sessions":month["sessions"],"coverage":month["coverage"],
                              "range_position":(spot-ml)/(mh-ml),
                              "prior_day_range_vs_mean":width/avg,
                              "distance_to_high_in_mean_ranges":(mh-spot)/avg,
                              "distance_from_low_in_mean_ranges":(spot-ml)/avg}
        return out
    except (ValueError,TypeError,KeyError,OverflowError):
        return {"quality":"UNAVAILABLE"}


def reversal_evidence(view):
    out=geometry(view)
    if out["quality"]!="OBSERVED_SPOT_GEOMETRY":
        return out
    out["bullish"]["rejection"]=rejection_label(view,"BUY")
    out["bearish"]["rejection"]=rejection_label(view,"SELL")
    return out


def positioning_evidence(view):
    out=geometry(view)
    if out["quality"]!="OBSERVED_SPOT_GEOMETRY":
        return out
    # Price geometry does not prove an OI quadrant or dealer flow.
    out["regime_direction"]={"SHORT_COVERING":"bullish","LONG_BUILD_UP":"bullish",
                             "LONG_UNWINDING":"bearish","SHORT_BUILD_UP":"bearish"}
    out["oi_confirmation"]="INDEPENDENT_REQUIRED"
    return out


def iv_evidence(view):
    out=geometry(view)
    if out["quality"]=="OBSERVED_SPOT_GEOMETRY":
        out["iv_confirmation"]="INDEPENDENT_REQUIRED"
    return out
