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
