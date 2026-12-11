"""Bounded intraday spot geometry; advisory only, no order or entry decision."""
from __future__ import annotations

from math import isfinite
from typing import Sequence

from .models import SpotBar

MINUTE_NS = 60_000_000_000
OPENING_BARS = 15
REGIME_BARS = 15


def _valid_price(value):
    return type(value) in (int, float) and isfinite(value) and value > 0


def _valid_bar(bar):
    return (type(bar.timestamp_ns) is int
            and all(_valid_price(v) for v in (bar.open, bar.high, bar.low, bar.close))
            and bar.low <= min(bar.open, bar.close) <= max(bar.open, bar.close) <= bar.high)


def market_structure(bars: Sequence[SpotBar], *, window, now_ns: int,
                     spot: float, spot_timestamp_ns: int) -> dict:
    """Use completed same-session observations only, never synthesize candles.

    Missing opening minutes leave the opening range unavailable; missing recent
    minutes leave regime unavailable. These are evidence limitations, not a
    quote-age gate. The newest spot may be old within the session; compare only
    bars completed before that actual observation, never future geometry.
    """
    result = {"quality": "UNAVAILABLE", "authorization": "OBSERVATION_ONLY",
              "opening_range": None, "regime": None, "recent_range": None,
              "failed_breakout": None, "support": None, "resistance": None}
    if window is None:
        return {**result, "quality": "MARKET_CLOSED"}
    day, start, end = window
    if not (type(now_ns) is int and type(spot_timestamp_ns) is int
            and start <= spot_timestamp_ns <= now_ns < end and _valid_price(spot)):
        return {**result, "quality": "SPOT_SESSION_UNVERIFIED"}
    # At most a regular trading session of minute identities; reject ambiguous
    # same-minute observations instead of silently choosing a value.
    if len(bars) > 780:
        return {**result, "quality": "HISTORY_LIMIT"}
    current = [bar for bar in bars if type(bar.timestamp_ns) is int
               and start <= bar.timestamp_ns < end
               and bar.timestamp_ns + MINUTE_NS <= spot_timestamp_ns]
    if (any(not _valid_bar(bar) or (bar.timestamp_ns-start) % MINUTE_NS
            for bar in current)
            or any(a.timestamp_ns >= b.timestamp_ns for a,b in zip(current,current[1:]))):
        return {**result, "quality": "INVALID_BAR_GEOMETRY"}
    if not current:
        # Spot identity remains valid even before the first completed bar.
        # Research can label its later outcomes without inventing geometry.
        return {**result, "quality": "WARMING", "session_date": day,
                "spot": spot, "spot_timestamp_ns": spot_timestamp_ns,
                "completed_through_ns": None}
    def levels(rows):
        return {"high": max(b.high for b in rows), "low": min(b.low for b in rows)}
    def zone(bounds):
        return ("ABOVE" if spot > bounds["high"] else "BELOW" if spot < bounds["low"]
                else "INSIDE")
    opening = current[:OPENING_BARS]
    if [bar.timestamp_ns for bar in opening] == [start+i*MINUTE_NS for i in range(OPENING_BARS)]:
        bounds = levels(opening)
        result["opening_range"] = {**bounds, "zone": zone(bounds),
            "distance_to_high": bounds["high"]-spot, "distance_from_low": spot-bounds["low"]}
    recent = current[-REGIME_BARS:]
    if len(recent) == REGIME_BARS and all(
            b.timestamp_ns-a.timestamp_ns == MINUTE_NS for a,b in zip(recent,recent[1:])):
        bounds = levels(recent[:-1])
        result["recent_range"] = {**bounds, "zone": zone(bounds)}
        prices = [recent[0].open, *(b.close for b in recent)]
        displacement = prices[-1]-prices[0]
        path = sum(abs(b-a) for a,b in zip(prices,prices[1:]))
        width = max(b.high for b in recent)-min(b.low for b in recent)
        efficiency = abs(displacement)/path if path else 0.0
        # Provisional, explicit research labels; never a live gate.
        directional = width > 0 and efficiency >= .65 and abs(displacement)/width >= .60
        regime = ("TREND_UP" if displacement > 0 else "TREND_DOWN") if directional else "BALANCED_OR_MIXED"
        result["regime"] = {"label": regime, "efficiency": round(efficiency,4),
                            "displacement_points": displacement, "range_points": width,
                            "completed_bars": len(recent)}
        last = recent[-1]
        # A completed wick through a level followed by a close and latest
        # spot back inside is a failed-breakout observation, not proof of intent.
        up = last.high > bounds["high"] and bounds["low"] <= last.close <= bounds["high"]
        down = last.low < bounds["low"] and bounds["low"] <= last.close <= bounds["high"]
        if bounds["low"] <= spot <= bounds["high"] and (up or down):
            result["failed_breakout"] = {"side": "BOTH" if up and down else "UP" if up else "DOWN",
                "reference_high": bounds["high"], "reference_low": bounds["low"],
                "bar_timestamp_ns": last.timestamp_ns, "close": last.close}
    named = []
    for name in ("opening_range","recent_range"):
        bounds = result[name]
        if bounds is not None:
            named.extend(({"name":name+"_high","price":bounds["high"]},
                          {"name":name+"_low","price":bounds["low"]}))
    below = [item for item in named if item["price"] <= spot]
    above = [item for item in named if item["price"] >= spot]
    if below:
        nearest = max(below,key=lambda item:item["price"])
        result["support"] = {**nearest,"distance_points":spot-nearest["price"]}
    if above:
        nearest = min(above,key=lambda item:item["price"])
        result["resistance"] = {**nearest,"distance_points":nearest["price"]-spot}
    result.update(quality="OBSERVED" if named else "WARMING", session_date=day,
                  spot=spot, spot_timestamp_ns=spot_timestamp_ns,
                  completed_through_ns=current[-1].timestamp_ns+MINUTE_NS)
    return result


def directional_context(structure: dict, direction: str) -> dict:
    """Separate aligned pressure and countertrend rejection evidence.

    Observational only: a trend does not disprove a genuine reversal.
    """
    regime = structure.get("regime") or {}
    label = regime.get("label")
    if structure.get("quality") != "OBSERVED" or direction not in {"BULLISH","BEARISH"}:
        return {"label": "UNAVAILABLE", "authorization": "OBSERVATION_ONLY"}
    expected = "TREND_UP" if direction == "BULLISH" else "TREND_DOWN"
    opposing = "TREND_DOWN" if direction == "BULLISH" else "TREND_UP"
    trap_side = "DOWN" if direction == "BULLISH" else "UP"
    rejection = (structure.get("failed_breakout") or {}).get("side")
    if label == opposing:
        classification = ("COUNTERTREND_REJECTION_OBSERVED" if rejection == trap_side
                          else "COUNTERTREND_UNCONFIRMED")
    elif label == expected:
        classification = "TREND_ALIGNED"
    elif label == "BALANCED_OR_MIXED":
        classification = "BALANCED_OR_MIXED"
    else:
        classification = "UNAVAILABLE"
    return {"label": classification, "regime": label,
            "rejection_side": rejection, "authorization": "OBSERVATION_ONLY"}
