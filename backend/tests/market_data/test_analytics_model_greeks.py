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



@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_greeks_reject_discount_factor_overflow_as_domain_error(option_type):
    with pytest.raises(ValueError, match="discount factors"):
        black_scholes_greeks(option_type, 100, 100, 1, 0.2, -1000.0, 0.0)


def test_greeks_worker_preserves_contract_identity_and_accounts_for_partial_failures():
    from app.analytics.model_greeks import run_model_greeks

    result = run_model_greeks({
        "risk_free_rate": 0.065,
        "dividend_yield": 0.01,
        "contracts": [
            {
                "contract_id": "NIFTY-25000-CE",
                "source_timestamp_ns": 1_800_000_000_000_000_000,
                "option_type": "CE",
                "spot": 25000,
                "strike": 25000,
                "years_to_expiry": 14 / 365,
                "volatility": 0.22,
            },
            {
                "contract_id": "NIFTY-25000-PE",
                "option_type": "PE",
                "spot": 25000,
                "strike": 25000,
                "years_to_expiry": 14 / 365,
                "volatility": 0,
            },
        ],
    })
    assert result["schema"] == "analytics-greeks-result-v1"
    assert result["accepted"] == 2
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert result["results"][0]["contract_id"] == "NIFTY-25000-CE"
    assert result["results"][0]["source_timestamp_ns"] == 1_800_000_000_000_000_000
    assert result["results"][0]["gamma"] > 0
    assert result["results"][0]["vega_per_volatility_unit"] > 0
    assert result["results"][1]["status"] == "invalid"
    assert result["results"][1]["contract_id"] == "NIFTY-25000-PE"
    assert "source_timestamp_ns" not in result["results"][1]


def test_greeks_worker_rejects_duplicate_contract_identity_and_invalid_batch():
    from app.analytics.model_greeks import run_model_greeks

    row = {
        "contract_id": "BANKNIFTY-50000-CE",
        "option_type": "CE",
        "spot": 50000,
        "strike": 50000,
        "years_to_expiry": 7 / 365,
        "volatility": 0.2,
    }
    result = run_model_greeks({
        "risk_free_rate": 0.06,
        "dividend_yield": 0.0,
        "contracts": [row, dict(row)],
    })
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert "duplicate contract_id" in result["results"][1]["error"]

    with pytest.raises(ValueError, match="between 1 and 256"):
        run_model_greeks({
            "risk_free_rate": 0.06,
            "dividend_yield": 0.0,
            "contracts": [],
        })


def test_greeks_worker_runs_inside_spawned_analytics_supervisor():
    import time

    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "app.analytics.model_greeks:run_model_greeks",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=0,
            shutdown_timeout_seconds=2,
            max_payload_bytes=16 * 1024,
            max_result_bytes=16 * 1024,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit({
            "risk_free_rate": 0.065,
            "dividend_yield": 0.01,
            "contracts": [{
                "contract_id": "NIFTY-25000-CE",
                "option_type": "CE",
                "spot": 25000,
                "strike": 25000,
                "years_to_expiry": 14 / 365,
                "volatility": 0.22,
            }, {
                "contract_id": "NIFTY-25100-PE",
                "source_timestamp_ns": 1_800_000_000_000_000_789,
                "option_type": "PE",
                "spot": 25000,
                "strike": 25100,
                "years_to_expiry": 14 / 365,
                "volatility": 0,
            }],
        })
        assert job_id is not None
        deadline = time.monotonic() + 5
        results = []
        while time.monotonic() < deadline and not results:
            results = supervisor.poll_results()
            if not results:
                time.sleep(0.01)
        assert len(results) == 1
        assert results[0]["job_id"] == job_id
        assert results[0]["ok"] is True
        assert results[0]["value"]["accepted"] == 2
        assert results[0]["value"]["succeeded"] == 1
        assert results[0]["value"]["failed"] == 1
        assert results[0]["value"]["results"][0]["contract_id"] == "NIFTY-25000-CE"
        invalid = results[0]["value"]["results"][1]
        assert invalid["status"] == "invalid"
        assert invalid["contract_id"] == "NIFTY-25100-PE"
        assert invalid["source_timestamp_ns"] == 1_800_000_000_000_000_789
    finally:
        supervisor.stop()



def test_volatility_surface_enforces_bounded_point_count_for_iterables():
    rows = (
        {"expiry": "2027-01-07", "strike": 25000 + index,
         "option_type": "CE", "implied_volatility": 0.2}
        for index in range(3)
    )
    with pytest.raises(ValueError, match="exceeds max_points=2"):
        build_volatility_surface(rows, max_points=2)


@pytest.mark.parametrize("max_points", [0, -1, 4097, True, 1.5])
def test_volatility_surface_rejects_invalid_point_limit(max_points):
    with pytest.raises(ValueError, match="max_points"):
        build_volatility_surface([], max_points=max_points)



@pytest.mark.parametrize("expiry", ["2027-02-30", "2027/01/07", "2027-1-7", ""])
def test_volatility_surface_rejects_non_calendar_or_non_iso_expiry(expiry):
    with pytest.raises(ValueError, match="expiry"):
        build_volatility_surface([{
            "expiry": expiry,
            "strike": 25000,
            "option_type": "CE",
            "implied_volatility": 0.2,
        }])



def test_greeks_worker_preserves_provenance_for_duplicate_and_numerically_invalid_rows():
    from app.analytics.model_greeks import run_model_greeks

    duplicate = {
        "contract_id": "NIFTY-25000-CE",
        "source_timestamp_ns": 1_800_000_000_000_000_123,
        "option_type": "CE",
        "spot": 25000,
        "strike": 25000,
        "years_to_expiry": 14 / 365,
        "volatility": 0.22,
    }
    invalid = {
        "contract_id": "NIFTY-25100-PE",
        "source_timestamp_ns": 1_800_000_000_000_000_456,
        "option_type": "PE",
        "spot": 25000,
        "strike": 25100,
        "years_to_expiry": 14 / 365,
        "volatility": 0,
    }
    result = run_model_greeks({
        "risk_free_rate": 0.06,
        "dividend_yield": 0.01,
        "contracts": [duplicate, dict(duplicate), invalid],
    })

    assert result["accepted"] == 3
    assert result["succeeded"] == 1
    assert result["failed"] == 2
    assert result["results"][1]["status"] == "invalid"
    assert result["results"][1]["contract_id"] == duplicate["contract_id"]
    assert result["results"][1]["source_timestamp_ns"] == duplicate["source_timestamp_ns"]
    assert result["results"][2]["status"] == "invalid"
    assert result["results"][2]["contract_id"] == invalid["contract_id"]
    assert result["results"][2]["source_timestamp_ns"] == invalid["source_timestamp_ns"]
    assert result["succeeded"] + result["failed"] == result["accepted"]



def test_greeks_worker_applies_identity_duplicate_guard_before_row_semantics():
    from app.analytics.model_greeks import run_model_greeks

    row = {
        "contract_id": "NIFTY-25000-CE",
        "source_timestamp_ns": 1_800_000_000_000_000_123,
        "option_type": "CE",
        "spot": 25000,
        "strike": 25000,
        "years_to_expiry": 14 / 365,
        "volatility": 0.22,
    }
    duplicate_with_other_invalid_field = {
        **row,
        "option_type": "INVALID",
    }
    result = run_model_greeks({
        "risk_free_rate": 0.06,
        "dividend_yield": 0.01,
        "contracts": [row, duplicate_with_other_invalid_field],
    })

    assert result["accepted"] == 2
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    rejected = result["results"][1]
    assert rejected["status"] == "invalid"
    assert rejected["contract_id"] == row["contract_id"]
    assert rejected["source_timestamp_ns"] == row["source_timestamp_ns"]
    assert "duplicate contract_id" in rejected["error"]

def test_call_and_put_greeks_obey_european_parity_invariants():
    spot, strike, years, volatility, rate, dividend = 25000.0, 25200.0, 0.21, 0.29, 0.052, 0.013
    call = black_scholes_greeks("CE", spot, strike, years, volatility, rate, dividend)
    put = black_scholes_greeks("PE", spot, strike, years, volatility, rate, dividend)
    discounted_dividend = math.exp(-dividend * years)

    assert call.delta - put.delta == pytest.approx(discounted_dividend, rel=1e-12)
    assert call.gamma == pytest.approx(put.gamma, rel=1e-12)
    assert call.vega_per_volatility_unit == pytest.approx(put.vega_per_volatility_unit, rel=1e-12)
    assert call.vanna_per_volatility_unit == pytest.approx(put.vanna_per_volatility_unit, rel=1e-12)
    assert call.vomma_per_volatility_unit == pytest.approx(put.vomma_per_volatility_unit, rel=1e-12)


@pytest.mark.parametrize("option_type", [None, 1, True, ["CE"], {"value": "CE"}])
def test_volatility_surface_rejects_non_string_option_type(option_type):
    with pytest.raises(ValueError, match="option_type must be CE or PE"):
        build_volatility_surface([{
            "expiry": "2027-01-07",
            "strike": 25000,
            "option_type": option_type,
            "implied_volatility": 0.2,
        }])
