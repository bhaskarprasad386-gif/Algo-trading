"""Detached previous-session evidence stratification. No entry gate or score."""
from math import isfinite

LABELS=("SUPPORTIVE_REJECTION","ADVERSE_EXTENSION","NEAR_DIRECTIONAL_LEVEL",
        "NEUTRAL","UNKNOWN")


def label(view,direction):
    if (not view or view.get("quality")!="PREVIOUS_SESSION_SPOT_CONTEXT" or
            direction not in ("BUY","SELL")):
        return "UNKNOWN"
    rejection=view.get("rejection") or {}
    if rejection.get("quality")!="SAMPLED_SPOT_CONTEXT":
        return "UNKNOWN"
    key="pdl" if direction=="BUY" else "pdh"
    state=rejection.get(key)
    if state in ("EARLY_REJECTION_CANDIDATE","RECLAIM_OBSERVED","NEAR_RECLAIM"):
        return "SUPPORTIVE_REJECTION"
    if state=="BREACH_EXTENDING":
        return "ADVERSE_EXTENSION"
    if state in ("OUTSIDE_AT_ATTACH","OUTSIDE_UNVERIFIED_BREACH","RETURN_FROM_UNVERIFIED_BREACH"):
        return "UNKNOWN"
    distance=view.get("distance_from_low" if direction=="BUY" else "distance_to_high")
    band=rejection.get("rejection_band_points")
    if (type(distance) in (int,float) and isfinite(distance) and
            type(band) in (int,float) and isfinite(band) and 0<=distance<=band):
        return "NEAR_DIRECTIONAL_LEVEL"
    return "NEUTRAL"


# Fixed descriptive bins, not optimized thresholds or entry recommendations.
GEOMETRY_LABELS=("BEYOND_DIRECTIONAL_BOUNDARY","BEYOND_OPPOSITE_BOUNDARY",
                 "PRIOR_RANGE_DIRECTIONAL_HALF","PRIOR_RANGE_OPPOSITE_HALF","UNKNOWN")
MONTH_LABELS=("ABOVE_OBSERVED_MONTH","BELOW_OBSERVED_MONTH","INSIDE_OBSERVED_MONTH","UNKNOWN")


def frozen_geometry(view,direction):
    if not isinstance(view,dict) or view.get("quality")!="PREVIOUS_SESSION_SPOT_CONTEXT" or direction not in ("BUY","SELL"):
        return "UNKNOWN","UNKNOWN"
    try:
        position=view.get("range_position")
        if type(position) not in (int,float) or not isfinite(position):
            return "UNKNOWN","UNKNOWN"
        directional=position if direction=="BUY" else 1-position
        prior=("BEYOND_DIRECTIONAL_BOUNDARY" if directional>1 else
               "BEYOND_OPPOSITE_BOUNDARY" if directional<0 else
               "PRIOR_RANGE_DIRECTIONAL_HALF" if directional>=.5 else "PRIOR_RANGE_OPPOSITE_HALF")
        monthly="UNKNOWN"
        month=view.get("month_context")
        if isinstance(month,dict) and month.get("coverage")=="OBSERVED_SESSIONS_ONLY":
            close,delta,high,low=(view["previous_close"],view["close_deviation"],month["high"],month["low"])
            if all(type(x) in (int,float) and isfinite(x) for x in (close,delta,high,low)) and high>low:
                spot=close+delta
                if isfinite(spot) and spot>0:
                    monthly="ABOVE_OBSERVED_MONTH" if spot>high else "BELOW_OBSERVED_MONTH" if spot<low else "INSIDE_OBSERVED_MONTH"
        return prior,monthly
    except (KeyError,ValueError,TypeError,OverflowError):
        return "UNKNOWN","UNKNOWN"


def outcome_summary(counts):
    target=counts.get("TARGET_FIRST",0)
    invalid=counts.get("INVALIDATION_FIRST",0)
    no_touch=counts.get("NO_TOUCH_WITHIN_HORIZON",0)
    censored=sum(v for k,v in counts.items() if k.startswith("CENSORED_"))
    resolved=target+invalid
    evaluable=resolved+no_touch
    total=sum(counts.values())
    if evaluable+censored!=total:
        raise ValueError("unrecognized outcome in daily cohort")
    return {"total":total,"target_first":target,"invalidation_first":invalid,
            "no_touch":no_touch,"censored":censored,"evaluable":evaluable,
            "resolved":resolved,
            "target_first_fraction_of_evaluable":round(target/evaluable,6) if evaluable else None,
            "target_first_fraction_of_resolved":round(target/resolved,6) if resolved else None}
