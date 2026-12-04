"""Strict adapter from canonical Shared Runner records to isolated option analytics.

This adapter is deliberately pure: it does not read runner state, select quotes,
apply freshness cutoffs, or infer a risk-free rate. Callers pair the option with
its underlying index record and explicitly choose the market-price observation.
"""
from __future__ import annotations

from datetime import date, datetime
from math import isfinite

from app.analytics.option_pricing import OptionPricingInput
from app.market_data.contracts import InstrumentType, MarketDataRecord


def build_option_pricing_input(
    option_record: MarketDataRecord,
    spot_record: MarketDataRecord,
    *,
    option_price: float,
    risk_free_rate: float,
    valuation_time: datetime,
    dividend_yield: float = 0.0,
) -> OptionPricingInput:
    """Build a model input from one option record and its matching index spot.

    `option_price` is intentionally mandatory: the caller must select LTP,
    midpoint, or another approved market-price source. The adapter never makes
    that trading/data-quality decision on behalf of the caller.

    Expiry must be an ISO-8601 date (YYYY-MM-DD). Broker-specific expiry
    normalization belongs in the instrument-master boundary, not this model.
    No timestamp-age threshold is applied; the original record timestamps
    remain available to the caller for observability and policy decisions.
    """
    if not isinstance(option_record, MarketDataRecord):
        raise TypeError("option_record must be a MarketDataRecord")
    if not isinstance(spot_record, MarketDataRecord):
        raise TypeError("spot_record must be a MarketDataRecord")
    if option_record.instrument_type is not InstrumentType.OPTION:
        raise ValueError("option_record must describe an option instrument")
    if spot_record.instrument_type is not InstrumentType.INDEX:
        raise ValueError("spot_record must describe an index instrument")

    underlying = str(option_record.underlying or "").strip().upper()
    spot_symbol = str(spot_record.symbol or "").strip().upper()
    if not underlying:
        raise ValueError("option record is missing its underlying")
    if spot_symbol != underlying:
        raise ValueError("spot record does not match the option underlying")
    if option_record.strike is None or option_record.option_type is None:
        raise ValueError("option record is missing strike or option side")
    if spot_record.ltp is None or spot_record.ltp <= 0:
        raise ValueError("matching index spot record requires a positive LTP")
    if not isinstance(option_record.expiry, str) or not option_record.expiry.strip():
        raise ValueError("option record is missing an ISO expiry date")
    expiry_text = option_record.expiry.strip()
    try:
        expiry = date.fromisoformat(expiry_text)
    except ValueError as exc:
        raise ValueError("option expiry must use YYYY-MM-DD format") from exc
    if expiry.isoformat() != expiry_text:
        raise ValueError("option expiry must use canonical YYYY-MM-DD format")

    if isinstance(option_price, bool) or not isinstance(option_price, (int, float)) or not isfinite(float(option_price)):
        raise ValueError("option_price must be finite")
    if option_price <= 0:
        raise ValueError("option_price must be positive")
    if not isinstance(valuation_time, datetime) or valuation_time.tzinfo is None or valuation_time.utcoffset() is None:
        raise ValueError("valuation_time must be timezone-aware")

    return OptionPricingInput(
        spot=float(spot_record.ltp),
        strike=float(option_record.strike),
        option_type=option_record.option_type.value,
        expiry=expiry,
        valuation_time=valuation_time,
        option_price=float(option_price),
        risk_free_rate=risk_free_rate,
        dividend_yield=dividend_yield,
    )


__all__ = ["build_option_pricing_input"]
