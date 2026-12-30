"""Advisory price-reaction and strike-OI zone classification.

Futures OI is contract-wide: a futures price zone is *associated* with
contemporaneous contract OI change, never an exchange price-level OI book.
This module cannot issue orders, alerts, or scanner decisions.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite

from .market_intelligence_observation import Observation, OIChange

ALLOWED_UNDERLYINGS = frozenset({"NIFTY", "BANKNIFTY"})


@dataclass(frozen=True, slots=True)
class FuturesZoneEvidence:
    underlying: str
    contract_token: str
    expiry: str
    low: float
    high: float
    first_seen_ns: int
    last_seen_ns: int
    oi_delta: int
    price_delta: float
    observation_count: int
    classification: str
    provenance: str = "FUTURES_CONTRACT_OI_ASSOCIATED_WITH_PRICE_RANGE"


@dataclass(frozen=True, slots=True)
class StrikeOILevel:
    underlying: str
    expiry: str
    strike: float
    option_type: str
    token: str
    previous_oi: int
    current_oi: int
    previous_timestamp_ns: int
    current_timestamp_ns: int
    delta: int
    status: str = "OBSERVED_STRIKE_OI_CHANGE"


@dataclass(frozen=True, slots=True)
class ZoneAssessment:
    state: str
    reason: str
    tests: int
    sustained_breaks: int


def classify_positioning(price_delta: float, oi_delta: int) -> str:
    if price_delta > 0 and oi_delta > 0:
        return "LONG_BUILDUP_CANDIDATE"
    if price_delta < 0 and oi_delta > 0:
        return "SHORT_BUILDUP_CANDIDATE"
    if price_delta > 0 and oi_delta < 0:
        return "SHORT_COVERING_CANDIDATE"
    if price_delta < 0 and oi_delta < 0:
        return "LONG_UNWINDING_CANDIDATE"
    return "AMBIGUOUS"


def futures_zone_from_change(
    *, underlying: str, contract_token: str, expiry: str,
    observations: tuple[Observation, ...], oi_change: OIChange,
) -> FuturesZoneEvidence | None:
    """Associate a validated OI delta with observed prices over its interval.

    No interpolation or invented trade/OI-by-price allocation. A missing
    boundary sample fails closed rather than assigning OI to an arbitrary zone.
    """
    if (underlying not in ALLOWED_UNDERLYINGS or not contract_token or not expiry
            or oi_change.timestamp_ns <= oi_change.previous_timestamp_ns
            or oi_change.delta == 0 or not observations):
        return None
    interval = tuple(row for row in observations
                     if oi_change.previous_timestamp_ns <= row.timestamp_ns
                     <= oi_change.timestamp_ns)
    if (len(interval) < 2
            or interval[0].timestamp_ns != oi_change.previous_timestamp_ns
            or interval[-1].timestamp_ns != oi_change.timestamp_ns
            or any(b.timestamp_ns <= a.timestamp_ns for a, b in zip(interval, interval[1:]))
            or any(not isfinite(row.price) or row.price <= 0 for row in interval)):
        return None
    delta = interval[-1].price - interval[0].price
    return FuturesZoneEvidence(
        underlying, contract_token, expiry,
        min(row.price for row in interval), max(row.price for row in interval),
        interval[0].timestamp_ns, interval[-1].timestamp_ns, oi_change.delta,
        delta, len(interval), classify_positioning(delta, oi_change.delta))


def strike_oi_change(*, underlying: str, expiry: str, strike: float,
                     option_type: str, token: str,
                     previous_oi: int, current_oi: int,
                     previous_timestamp_ns: int,
                     current_timestamp_ns: int) -> StrikeOILevel | None:
    if (underlying not in ALLOWED_UNDERLYINGS or not expiry or not token
            or option_type not in {"CE", "PE"} or not isfinite(strike) or strike <= 0
            or type(previous_oi) is not int or type(current_oi) is not int
            or min(previous_oi, current_oi) < 0
            or type(previous_timestamp_ns) is not int
            or type(current_timestamp_ns) is not int
            or not 0 < previous_timestamp_ns < current_timestamp_ns):
        return None
    return StrikeOILevel(underlying, expiry, strike, option_type, token,
                         previous_oi, current_oi, previous_timestamp_ns,
                         current_timestamp_ns, current_oi - previous_oi)


def assess_zone(*, low: float, high: float, observed_prices: tuple[float, ...],
                minimum_confirmations: int = 2, minimum_breaks: int = 2,
                tolerance: float = 0.0) -> ZoneAssessment:
    """Consecutive outside-zone closes indicate acceptance, not one wick.

    Direction-agnostic advisory state: no support/resistance direction or
    market intent is inferred without an external structural context.
    """
    if (not isfinite(low) or not isfinite(high) or low <= 0 or high < low
            or not isfinite(tolerance) or tolerance < 0
            or type(minimum_confirmations) is not int or minimum_confirmations < 1
            or type(minimum_breaks) is not int or minimum_breaks < 2
            or any(not isfinite(price) or price <= 0 for price in observed_prices)):
        raise ValueError("invalid zone assessment")
    tests = sum(low-tolerance <= price <= high+tolerance for price in observed_prices)
    side = 0
    consecutive = 0
    sustained = 0
    for price in observed_prices:
        current_side = -1 if price < low-tolerance else 1 if price > high+tolerance else 0
        consecutive = consecutive + 1 if current_side and current_side == side else (1 if current_side else 0)
        side = current_side
        if consecutive == minimum_breaks:
            sustained += 1
    if sustained:
        return ZoneAssessment("INVALIDATED", "SUSTAINED_OUTSIDE_ZONE", tests, sustained)
    if tests >= minimum_confirmations:
        return ZoneAssessment("TESTED", "REPEATED_IN_ZONE_OBSERVATIONS", tests, 0)
    return ZoneAssessment("CANDIDATE", "INSUFFICIENT_CONFIRMATIONS", tests, 0)
