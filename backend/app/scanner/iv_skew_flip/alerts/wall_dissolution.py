"""Fail-closed, research-only OI wall dissolution observation.

OI must be a unique newer observation; quote refresh alone cannot imply OI
change. No inference of actual short-covering or executed order aggression.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite

@dataclass(frozen=True, slots=True)
class WallPoint:
    token: str
    expiry: str
    session: str
    option_type: str
    strike: float
    oi: int
    oi_observed_ns: int
    quote_ns: int
    premium: float
    spot: float

def observe_wall_dissolution(previous: WallPoint, current: WallPoint, *,
                             now_ns: int, max_quote_age_seconds: int = 10,
                             max_oi_interval_seconds: int = 600,
                             max_oi_age_seconds: int = 600):
    base = {"authorization": "OBSERVATION_ONLY", "status": "UNAVAILABLE",
            "wall_oi_change": None, "wall_oi_change_pct": None,
            "premium_change": None, "price_near_wall": None}
    if (type(now_ns) is not int or now_ns <= 0
            or type(max_quote_age_seconds) is not int or max_quote_age_seconds <= 0
            or type(max_oi_interval_seconds) is not int or max_oi_interval_seconds <= 0
            or type(max_oi_age_seconds) is not int or max_oi_age_seconds <= 0):
        return {**base, "status": "INVALID_ARGUMENTS"}
    for p in (previous, current):
        if (not p.token or not p.expiry or not p.session or p.option_type not in ("CE", "PE")
                or type(p.oi) is not int or p.oi < 0
                or type(p.oi_observed_ns) is not int or p.oi_observed_ns <= 0
                or type(p.quote_ns) is not int or p.quote_ns <= 0
                or any(type(v) not in (int,float) or not isfinite(v) or v <= 0
                       for v in (p.strike,p.premium,p.spot))
                or p.oi_observed_ns > p.quote_ns or p.quote_ns > now_ns):
            return {**base, "status": "INVALID_SOURCE_OBSERVATION"}
    if ((previous.token,previous.expiry,previous.session,previous.option_type,previous.strike)
            != (current.token,current.expiry,current.session,current.option_type,current.strike)):
        return {**base, "status": "CONTRACT_OR_SESSION_SHIFT"}
    if (current.quote_ns <= previous.quote_ns
            or current.oi_observed_ns <= previous.oi_observed_ns):
        return {**base, "status": "OI_NOT_DISTINCT_OR_ADVANCING"}
    if (current.oi_observed_ns - previous.oi_observed_ns
            > max_oi_interval_seconds * 1_000_000_000):
        return {**base, "status": "OI_COVERAGE_GAP"}
    if now_ns-current.quote_ns > max_quote_age_seconds * 1_000_000_000:
        return {**base, "status": "STALE_QUOTE"}
    if now_ns-current.oi_observed_ns > max_oi_age_seconds * 1_000_000_000:
        return {**base, "status": "STALE_OI_CAPTURE"}
    delta = current.oi-previous.oi
    pct = 100*delta/previous.oi if previous.oi > 0 else None
    premium_change = current.premium-previous.premium
    weakening = delta < 0 and premium_change > 0
    return {**base, "status": "OBSERVED",
            "wall_oi_change": delta, "wall_oi_change_pct": pct,
            "premium_change": premium_change, "weakening_hypothesis": weakening,
            "candidate_direction": ("BULLISH" if current.option_type == "CE" else "BEARISH")
                                   if weakening else None,
            "price_distance_to_wall": abs(current.spot-current.strike),
            "price_near_wall": None,
            "source_oi_interval_ns": [previous.oi_observed_ns,current.oi_observed_ns],
            "source_quote_interval_ns": [previous.quote_ns,current.quote_ns],
            "provenance": "OI_CHANGE_PLUS_PREMIUM_NOT_TRADER_POSITION_PROOF"}
