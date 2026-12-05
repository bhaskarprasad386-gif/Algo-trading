import math

import pytest

from app.analytics.model_greeks import black_scholes_greeks, build_volatility_surface
from app.analytics.model_iv import black_scholes_price


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_black_scholes_greeks_are_finite_and_have_expected_signs(option_type):
    values = black_scholes_greeks(option_type, 25000, 25000, 30 / 365, 0.22, 0.065, 0.01)
    assert all(math.isfinite(value) for value in (
        values.delta, values.gamma, values.vega_per_volatility_unit,
        values.theta_per_year, values.rho_per_rate_unit,
    ))
    assert values.gamma > 0
    assert values.vega_per_volatility_unit > 0
    if option_type == "CE":
        assert 0 < values.delta < 1
        assert values.rho_per_rate_unit > 0
    else:
        assert -1 < values.delta < 0
        assert values.rho_per_rate_unit < 0


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_greeks_match_finite_difference_price_sensitivities(option_type):
    spot, strike, years, vol, rate, carry = 25000, 25100, 0.12, 0.24, 0.06, 0.01
    g = black_scholes_greeks(option_type, spot, strike, years, vol, rate, carry)
    h = 0.5
    up = black_scholes_price(option_type, spot + h, strike, years, vol, rate, carry)
    down = black_scholes_price(option_type, spot - h, strike, years, vol, rate, carry)
    center = black_scholes_price(option_type, spot, strike, years, vol, rate, carry)
    delta_fd = (up - down) / (2 * h)
    gamma_fd = (up - 2 * center + down) / (h * h)
    assert g.delta == pytest.approx(delta_fd, rel=2e-5, abs=2e-6)
    assert g.gamma == pytest.approx(gamma_fd, rel=2e-3, abs=2e-7)


def test_greeks_reject_invalid_contract_inputs():
    with pytest.raises(ValueError, match="option_type"):
        black_scholes_greeks("XX", 100, 100, 1, 0.2, 0.05, 0.0)
    with pytest.raises(ValueError, match="spot"):
        black_scholes_greeks("CE", 0, 100, 1, 0.2, 0.05, 0.0)
    with pytest.raises(ValueError, match="finite"):
        black_scholes_greeks("PE", 100, 100, 1, 0.2, float("nan"), 0.0)


def test_volatility_surface_is_deterministically_sorted_and_explicitly_point_only():
    surface = build_volatility_surface([
        {"expiry": "2027-01-07", "strike": 25200, "option_type": "PE", "implied_volatility": 0.24},
        {"expiry": "2026-12-31", "strike": 25000, "option_type": "CE", "implied_volatility": 0.21},
        {"expiry": "2026-12-31", "strike": 24900, "option_type": "PE", "implied_volatility": 0.23},
    ])
    assert surface["schema"] == "point-volatility-surface-v1"
    assert surface["interpolation"] == "none"
    assert surface["arbitrage_repair"] == "none"
    assert surface["point_count"] == 3
    assert surface["expiry_count"] == 2
    assert [(p["expiry"], p["strike"], p["option_type"]) for p in surface["points"]] == [
        ("2026-12-31", 24900.0, "PE"),
        ("2026-12-31", 25000.0, "CE"),
        ("2027-01-07", 25200.0, "PE"),
    ]


@pytest.mark.parametrize("rows", [
    [{"expiry": "2027-01-01", "strike": 100, "option_type": "CE", "implied_volatility": 0.2},
     {"expiry": "2027-01-01", "strike": 100, "option_type": "CE", "implied_volatility": 0.3}],
    [{"expiry": "", "strike": 100, "option_type": "CE", "implied_volatility": 0.2}],
    [{"expiry": "2027-01-01", "strike": 100, "option_type": "XX", "implied_volatility": 0.2}],
    [{"expiry": "2027-01-01", "strike": 100, "option_type": "PE", "implied_volatility": 0}],
])
def test_volatility_surface_rejects_ambiguous_or_invalid_points(rows):
    with pytest.raises(ValueError):
        build_volatility_surface(rows)


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_greeks_vega_theta_and_rho_match_finite_difference_units(option_type):
    spot, strike, years, vol, rate, carry = 25000, 25100, 0.18, 0.27, 0.055, 0.012
    greeks = black_scholes_greeks(option_type, spot, strike, years, vol, rate, carry)

    vol_bump = 1e-5
    vol_up = black_scholes_price(option_type, spot, strike, years, vol + vol_bump, rate, carry)
    vol_down = black_scholes_price(option_type, spot, strike, years, vol - vol_bump, rate, carry)
    vega_fd = (vol_up - vol_down) / (2 * vol_bump)

    time_bump = 1e-6
    time_up = black_scholes_price(option_type, spot, strike, years + time_bump, vol, rate, carry)
    time_down = black_scholes_price(option_type, spot, strike, years - time_bump, vol, rate, carry)
    theta_fd = -(time_up - time_down) / (2 * time_bump)

    rate_bump = 1e-6
    rate_up = black_scholes_price(option_type, spot, strike, years, vol, rate + rate_bump, carry)
    rate_down = black_scholes_price(option_type, spot, strike, years, vol, rate - rate_bump, carry)
    rho_fd = (rate_up - rate_down) / (2 * rate_bump)

    assert greeks.vega_per_volatility_unit == pytest.approx(vega_fd, rel=2e-7, abs=2e-6)
    assert greeks.theta_per_year == pytest.approx(theta_fd, rel=2e-7, abs=2e-6)
    assert greeks.rho_per_rate_unit == pytest.approx(rho_fd, rel=2e-7, abs=2e-6)


def test_volatility_surface_empty_input_is_a_valid_empty_point_surface():
    surface = build_volatility_surface([])
    assert surface["point_count"] == 0
    assert surface["expiry_count"] == 0
    assert surface["expiries"] == []
    assert surface["points"] == []


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_greeks_vanna_and_vomma_match_finite_difference_volatility_sensitivities(option_type):
    spot, strike, years, vol, rate, carry = 25000.0, 25200.0, 0.21, 0.29, 0.052, 0.013
    greeks = black_scholes_greeks(option_type, spot, strike, years, vol, rate, carry)

    bump = 1e-5
    delta_up = black_scholes_greeks(
        option_type, spot, strike, years, vol + bump, rate, carry
    ).delta
    delta_down = black_scholes_greeks(
        option_type, spot, strike, years, vol - bump, rate, carry
    ).delta
    vega_up = black_scholes_greeks(
        option_type, spot, strike, years, vol + bump, rate, carry
    ).vega_per_volatility_unit
    vega_down = black_scholes_greeks(
        option_type, spot, strike, years, vol - bump, rate, carry
    ).vega_per_volatility_unit

    vanna_fd = (delta_up - delta_down) / (2 * bump)
    vomma_fd = (vega_up - vega_down) / (2 * bump)
    assert greeks.vanna_per_volatility_unit == pytest.approx(vanna_fd, rel=2e-7, abs=2e-7)
    assert greeks.vomma_per_volatility_unit == pytest.approx(vomma_fd, rel=2e-7, abs=2e-6)
