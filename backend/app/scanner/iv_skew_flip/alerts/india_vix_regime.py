"""India VIX regime observations: causal, bounded and never signal-authorizing.

India VIX is NIFTY-derived 30-calendar-day implied volatility, not a
directional signal or an independent confirmation of NIFTY option IV.
This module does not own a socket or fetch broker data.
"""
from __future__ import annotations
from collections import deque
from dataclasses import dataclass
from math import isfinite

NS = 1_000_000_000
WINDOWS = (300, 900, 1800, 3600)

@dataclass(frozen=True, slots=True)
class VIXPoint:
    source_ns: int
    vix: float
    session: str
    source: str

class IndiaVIXRegime:
    def __init__(self, *, max_points=4096, max_gap_seconds=600,
                 max_age_seconds=90):
        if (type(max_points) is not int or not 2 <= max_points <= 10000
                or type(max_gap_seconds) is not int or not 0 < max_gap_seconds <= 3600
                or type(max_age_seconds) is not int or not 0 < max_age_seconds <= 600):
            raise ValueError("invalid VIX bounds")
        self._points = deque(maxlen=max_points)
        self._gap_ns = max_gap_seconds * NS
        self._age_ns = max_age_seconds * NS
        self._version = 0

    def reset(self):
        self._points.clear()
        self._version += 1

    def observe(self, point: VIXPoint, *, now_ns: int):
        base = {"authorization": "OBSERVATION_ONLY", "status": "UNAVAILABLE",
                "directional_confirmation": False, "version": self._version,
                "windows": {}}
        if (type(now_ns) is not int or now_ns <= 0
                or type(point.source_ns) is not int or point.source_ns <= 0
                or point.source_ns > now_ns
                or type(point.vix) not in (int, float) or not isfinite(point.vix)
                or not 0 < point.vix <= 150
                or not point.session or point.source != "BROKER_INDIA_VIX"):
            self.reset()
            return {**base, "status": "INVALID_SOURCE", "version": self._version}
        if now_ns-point.source_ns > self._age_ns:
            self.reset()
            return {**base, "status": "STALE_SOURCE", "version": self._version}
        if self._points:
            last = self._points[-1]
            if last.session != point.session:
                self.reset()
            elif point.source_ns <= last.source_ns:
                self.reset()
                return {**base, "status": "NON_MONOTONE_CAPTURE",
                        "version": self._version}
            elif point.source_ns-last.source_ns > self._gap_ns:
                self.reset()
        self._points.append(point)
        while self._points and point.source_ns-self._points[0].source_ns > WINDOWS[-1]*NS:
            self._points.popleft()
        windows = {}
        for seconds in WINDOWS:
            eligible = [p for p in self._points
                        if point.source_ns-p.source_ns <= seconds*NS]
            if len(eligible) < 2:
                windows[str(seconds//60)+"m"] = {"status": "WARMING"}
                continue
            first = eligible[0]
            elapsed = (point.source_ns-first.source_ns)/NS
            if elapsed < seconds * 0.8:
                windows[str(seconds//60)+"m"] = {"status": "WARMING", "observed_span_seconds": elapsed,
                                               "required_span_seconds": seconds * 0.8}
                continue
            delta = point.vix-first.vix
            windows[str(seconds//60)+"m"] = {
                "status": "OBSERVED", "change_points": delta,
                "change_pct": 100*delta/first.vix,
                "slope_points_per_min": delta/(elapsed/60),
                "span_seconds": elapsed, "capture_count": len(eligible)}
        return {**base, "status": "OBSERVED",
                "version": self._version, "latest_vix": point.vix,
                "last_source_ns": point.source_ns, "windows": windows,
                "regime": "CONTEXT_ONLY_NO_DIRECTIONAL_INFERENCE"}

def relative_strike_iv_to_vix(strike_iv_change_pp, vix_change_pp):
    """Advisory comparison only; correlated IV inputs are not independent votes."""
    if any(type(v) not in (int, float) or not isfinite(v)
           for v in (strike_iv_change_pp, vix_change_pp)):
        return {"authorization": "OBSERVATION_ONLY", "status": "INVALID_INPUT"}
    return {"authorization": "OBSERVATION_ONLY", "status": "OBSERVED",
            "relative_change_pp": strike_iv_change_pp-vix_change_pp,
            "warning": "CORRELATED_NIFTY_IV_AND_VIX_NOT_INDEPENDENT"}
