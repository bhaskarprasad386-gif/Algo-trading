from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest

from app.analytics.option_pricing import (
    OptionPricingInput,
    build_volatility_surface,
    calculate_option_analytics,
)


IST = ZoneInfo("Asia/Kolkata")
VALUATION = datetime(2026, 12, 4, 10, 0, tzinfo=IST)
EXPIRY = date(2026, 12, 31)


def _input(side="CE", *, price=120.0, strike=25000.0):
    return OptionPricingInput(
        spot=25000.0,
        strike=strike,
        option_type=side,
        expiry=EXPIRY,
        valuation_time=VALUATION,
        option_price=price,
        risk_free_rate=0.065,
        dividend_yield=0.0,
    )


@pytest.mark.parametrize("side", ["CE", "PE"])
def test_model_iv_solver_recovers_known_volatility(side):
    from app.analytics.option_pricing import _price, _time_to_expiry_years

    years = _time_to_expiry_years(EXPIRY, VALUATION)
    price = _price(25000.0, 25000.0, years, 0.065, 0.0, 0.20, side)
    result = calculate_option_analytics(_input(side, price=price))
    assert result.implied_volatility == pytest.approx(0.20, abs=1e-7)
    assert result.model_price == pytest.approx(price, abs=1e-6)
    assert result.gamma > 0
    assert result.vega_per_vol_point > 0


def test_call_and_put_delta_have_expected_sign():
    call = calculate_option_analytics(_input("CE", price=300.0))
    put = calculate_option_analytics(_input("PE", price=300.0))
    assert 0 < call.delta < 1
    assert -1 < put.delta < 0


def test_expired_option_is_rejected_at_1530_ist():
    expired = OptionPricingInput(
        spot=25000, strike=25000, option_type="CE",
        expiry=date(2026, 12, 4),
        valuation_time=datetime(2026, 12, 4, 15, 30, tzinfo=IST),
        option_price=100, risk_free_rate=0.065,
    )
    with pytest.raises(ValueError, match="expired"):
        calculate_option_analytics(expired)


def test_invalid_no_arbitrage_price_is_rejected():
    with pytest.raises(ValueError, match="no-arbitrage"):
        calculate_option_analytics(_input("CE", price=26000.0))


def test_surface_is_sorted_and_does_not_interpolate():
    first = calculate_option_analytics(_input("CE", price=300.0, strike=25000.0))
    second = calculate_option_analytics(_input("PE", price=130.0, strike=25100.0))
    surface = build_volatility_surface([second, first], valuation_time=VALUATION)
    assert len(surface.points) == 2
    assert surface.points == tuple(sorted(surface.points, key=lambda p: (p.expiry, p.strike, p.option_type)))
    assert surface.strikes == (25000.0, 25100.0)


def test_surface_rejects_duplicate_coordinates():
    result = calculate_option_analytics(_input("CE", price=300.0))
    with pytest.raises(ValueError, match="duplicate"):
        build_volatility_surface([result, result], valuation_time=VALUATION)


def test_valuation_time_must_be_timezone_aware():
    with pytest.raises(ValueError, match="timezone-aware"):
        OptionPricingInput(
            spot=25000, strike=25000, option_type="CE", expiry=EXPIRY,
            valuation_time=datetime(2026, 12, 4, 10, 0),
            option_price=100, risk_free_rate=0.065,
        )


def test_expiry_contract_rejects_datetime_subclass_of_date():
    with pytest.raises(TypeError, match="date, not a datetime"):
        OptionPricingInput(
            spot=25000, strike=25000, option_type="CE",
            expiry=datetime(2026, 12, 31, 15, 30, tzinfo=IST),
            valuation_time=VALUATION,
            option_price=120, risk_free_rate=0.065,
        )
