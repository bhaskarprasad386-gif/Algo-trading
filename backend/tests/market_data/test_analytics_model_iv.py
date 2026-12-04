import pytest

from app.analytics.model_iv import black_scholes_price, implied_volatility
from app.analytics.model_iv_worker import run_model_iv


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_model_iv_recovers_known_volatility_for_call_and_put(option_type):
    premium = black_scholes_price(option_type, 25000, 25000, 21 / 365, 0.235, 0.065, 0.01)
    result = implied_volatility(option_type, 25000, 25000, 21 / 365, premium, 0.065, 0.01)
    assert result.volatility == pytest.approx(0.235, abs=1e-6)
    assert result.absolute_price_error <= 1e-8
    assert result.iterations <= 160


@pytest.mark.parametrize(
    "kwargs",
    [
        {"option_type": "XX", "spot": 100, "strike": 100, "years": 1, "premium": 10, "rate": 0.05},
        {"option_type": "CE", "spot": 100, "strike": 100, "years": 1, "premium": 0, "rate": 0.05},
        {"option_type": "CE", "spot": 100, "strike": 100, "years": 1, "premium": 101, "rate": 0.05},
        {"option_type": "PE", "spot": 100, "strike": 100, "years": 0, "premium": 5, "rate": 0.05},
    ],
)
def test_model_iv_rejects_invalid_or_out_of_bounds_inputs(kwargs):
    with pytest.raises(ValueError):
        implied_volatility(**kwargs)


def test_model_iv_worker_returns_per_contract_validation_without_losing_valid_rows():
    premium = black_scholes_price("CE", 22000, 22000, 14 / 365, 0.21, 0.065)
    result = run_model_iv({
        "risk_free_rate": 0.065,
        "contracts": [
            {
                "option_type": "CE",
                "spot": 22000,
                "strike": 22000,
                "years_to_expiry": 14 / 365,
                "premium": premium,
            },
            {"option_type": "BAD", "spot": 22000, "strike": 22000, "years_to_expiry": 1, "premium": 100},
        ],
    })
    assert result["accepted"] == 2
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert result["results"][0]["implied_volatility"] == pytest.approx(0.21, abs=1e-6)
    assert result["results"][1]["status"] == "invalid"


def test_model_iv_worker_bounds_batch_size_and_requires_explicit_rate():
    with pytest.raises(ValueError, match="risk_free_rate"):
        run_model_iv({"contracts": [{"option_type": "CE"}]})
    with pytest.raises(ValueError, match="between 1 and 256"):
        run_model_iv({"risk_free_rate": 0.05, "contracts": []})
