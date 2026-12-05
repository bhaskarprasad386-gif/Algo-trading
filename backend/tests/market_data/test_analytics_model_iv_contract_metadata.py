from app.analytics.model_iv import black_scholes_price
from app.analytics.model_iv_worker import run_model_iv


def test_model_iv_result_declares_financial_conventions_and_caller_owned_expiry_basis():
    premium = black_scholes_price(
        "CE", 100.0, 100.0, 0.25, 0.2, 0.05, 0.01
    )
    result = run_model_iv({
        "risk_free_rate": 0.05,
        "dividend_yield": 0.01,
        "contracts": [{
            "option_type": "CE",
            "spot": 100.0,
            "strike": 100.0,
            "years_to_expiry": 0.25,
            "premium": premium,
        }],
    })

    assert result["rate_convention"] == "continuously_compounded"
    assert result["dividend_yield_convention"] == "continuous_yield"
    assert result["time_to_expiry_contract"] == {
        "input": "caller_supplied_year_fraction",
        "expiry_timestamp_timezone": "caller_owned_not_inferred",
        "day_count_convention": "caller_owned_not_inferred",
    }
    assert result["accepted"] == result["succeeded"] == 1
    assert result["failed"] == 0
