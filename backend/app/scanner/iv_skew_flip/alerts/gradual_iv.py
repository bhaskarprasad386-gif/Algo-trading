"""Fail-closed, observation-only broker-native IV trend research.

Never authorizes a live alert or changes Strategy A/B thresholds.
Callers must validate broker-native IV provenance before constructing IVPoint.
"""
from dataclasses import dataclass
from math import isfinite

NS = 1_000_000_000

@dataclass(frozen=True)
class IVPoint:
    capture_ns: int
    iv: float
    token: str
    expiry: str
    session: str

def observe_gradual_iv(points, *, now_ns, window_seconds=300,
                       minimum_distinct=4, minimum_span_seconds=120):
    base = {"authorization": "OBSERVATION_ONLY", "status": "WARMING",
            "slope_pp_per_minute": None, "net_change_pp": None,
            "positive_step_fraction": None, "distinct_captures": 0}
    if (type(now_ns) is not int or now_ns <= 0
            or type(window_seconds) is not int or window_seconds <= 0
            or type(minimum_distinct) is not int or minimum_distinct < 3
            or type(minimum_span_seconds) is not int or minimum_span_seconds <= 0
            or minimum_span_seconds > window_seconds):
        return {**base, "status": "INVALID_ARGUMENTS"}
    if points is None:
        return base
    if not isinstance(points, (list, tuple)):
        return {**base, "status": "INVALID_CAPTURE_SEQUENCE"}
    if not points:
        return base
    if any(not isinstance(p, IVPoint) for p in points):
        return {**base, "status": "INVALID_CAPTURE"}
    if any(type(p.capture_ns) is not int or not 0 < p.capture_ns <= now_ns
           or type(p.iv) not in (int, float) or not isfinite(p.iv) or p.iv <= 0
           or not p.token or not p.expiry or not p.session for p in points):
        return {**base, "status": "INVALID_CAPTURE"}
    if len({(p.token, p.expiry, p.session) for p in points}) != 1:
        return {**base, "status": "CONTRACT_OR_SESSION_SHIFT"}
    if any(b.capture_ns <= a.capture_ns for a, b in zip(points, points[1:])):
        return {**base, "status": "NON_MONOTONE_IV_CAPTURE"}
    recent = [p for p in points if now_ns-window_seconds*NS <= p.capture_ns]
    if len(recent) < minimum_distinct:
        return {**base, "distinct_captures": len(recent)}
    elapsed = (recent[-1].capture_ns-recent[0].capture_ns)/NS
    if elapsed < minimum_span_seconds:
        return {**base, "status": "INSUFFICIENT_OBSERVED_SPAN",
                "distinct_captures": len(recent)}
    changes = [b.iv-a.iv for a,b in zip(recent,recent[1:])]
    net = recent[-1].iv-recent[0].iv
    return {**base, "status": "OBSERVED", "net_change_pp": net,
            "slope_pp_per_minute": net/(elapsed/60),
            "positive_step_fraction": sum(d>0 for d in changes)/len(changes),
            "negative_step_fraction": sum(d<0 for d in changes)/len(changes),
            "distinct_captures": len(recent), "observed_span_seconds": elapsed,
            "first_capture_ns": recent[0].capture_ns,
            "last_capture_ns": recent[-1].capture_ns}
