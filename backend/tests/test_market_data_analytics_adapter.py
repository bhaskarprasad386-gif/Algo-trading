from datetime import datetime, timezone

import pytest

from app.analytics.market_data_adapter import build_option_pricing_input
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType


def _option(*, expiry="2027-01-28", underlying="NIFTY"):
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "OPTIDX", "12345"),
        symbol="NIFTY27JAN25000CE",
        instrument_type=InstrumentType.OPTION,
        timestamp_ns=1_800_000_000_000_000_000,
        underlying=underlying,
        expiry=expiry,
        strike=25000.0,
        option_type=OptionType.CALL,
        ltp=250.0,
        bid=249.0,
        ask=251.0,
    )


def _spot(*, symbol="NIFTY", ltp=25050.0):
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDEX", "999"),
        symbol=symbol,
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_800_000_000_000_000_000,
        ltp=ltp,
    )


def test_adapter_requires_explicit_price_and_rate_and_preserves_model_inputs():
    valuation = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)
    result = build_option_pricing_input(
        _option(), _spot(), option_price=251.0,
        risk_free_rate=0.065, valuation_time=valuation,
    )
    assert result.spot == 25050.0
    assert result.strike == 25000.0
    assert result.option_type == "CE"
    assert result.option_price == 251.0
    assert result.risk_free_rate == 0.065
    assert result.expiry.isoformat() == "2027-01-28"


def test_adapter_rejects_wrong_spot_underlying():
    with pytest.raises(ValueError, match="does not match"):
        build_option_pricing_input(
            _option(), _spot(symbol="BANKNIFTY"), option_price=251.0,
            risk_free_rate=0.065,
            valuation_time=datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc),
        )


def test_adapter_rejects_non_iso_expiry_instead_of_guessing():
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        build_option_pricing_input(
            _option(expiry="28JAN2027"), _spot(), option_price=251.0,
            risk_free_rate=0.065,
            valuation_time=datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc),
        )


def test_adapter_requires_timezone_aware_valuation_time():
    with pytest.raises(ValueError, match="timezone-aware"):
        build_option_pricing_input(
            _option(), _spot(), option_price=251.0, risk_free_rate=0.065,
            valuation_time=datetime(2026, 12, 4, 10, 0),
        )


def test_adapter_does_not_apply_hidden_quote_age_cutoff():
    # The deliberately old source timestamp is preserved; freshness policy is
    # an upstream caller decision, not a hidden rejection in this adapter.
    option = _option()
    spot = _spot()
    result = build_option_pricing_input(
        option, spot, option_price=251.0, risk_free_rate=0.065,
        valuation_time=datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc),
    )
    assert option.timestamp_ns == spot.timestamp_ns
    assert result.option_price == 251.0


def test_adapter_rejects_noncanonical_compact_iso_expiry():
    with pytest.raises(ValueError, match="canonical YYYY-MM-DD"):
        build_option_pricing_input(
            _option(expiry="20270128"), _spot(), option_price=251.0,
            risk_free_rate=0.065,
            valuation_time=datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc),
        )
