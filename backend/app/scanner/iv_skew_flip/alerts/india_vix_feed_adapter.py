"""Strict adapter for an already verified Angel One India VIX shared-feed tick.

No instrument discovery, socket ownership, subscriptions or synthetic fallback.
The caller must verify token mapping against the broker instrument master.
"""
from __future__ import annotations
from dataclasses import dataclass
from math import isfinite
from .india_vix_regime import VIXPoint

@dataclass(frozen=True, slots=True)
class VerifiedVIXTick:
    exchange: str
    symbol: str
    token: str
    ltp: float
    exchange_timestamp_ns: int
    session: str
    feed_owner: str
    instrument_master_verified: bool

def adapt_verified_vix_tick(tick: VerifiedVIXTick, *,
                            expected_token: str, now_ns: int):
    base = {"authorization": "OBSERVATION_ONLY", "status": "UNAVAILABLE",
            "point": None}
    if (type(tick.instrument_master_verified) is not bool
            or not expected_token or not tick.instrument_master_verified
            or tick.exchange != "NSE" or tick.symbol != "INDIA VIX"
            or tick.token != expected_token
            or tick.feed_owner != "ANGEL_ONE_SHARED_RUNNER"):
        return {**base, "status": "UNVERIFIED_INSTRUMENT_OR_FEED"}
    if (type(now_ns) is not int or now_ns <= 0
            or type(tick.exchange_timestamp_ns) is not int
            or not 0 < tick.exchange_timestamp_ns <= now_ns
            or now_ns-tick.exchange_timestamp_ns > 90_000_000_000
            or type(tick.ltp) not in (int,float) or not isfinite(tick.ltp)
            or not 0 < tick.ltp <= 150 or not tick.session):
        return {**base, "status": "INVALID_OR_STALE_TICK"}
    return {**base, "status": "VERIFIED",
            "point": VIXPoint(tick.exchange_timestamp_ns, float(tick.ltp),
                              tick.session, "BROKER_INDIA_VIX")}
