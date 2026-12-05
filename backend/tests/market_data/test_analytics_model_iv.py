import math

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
        {"option_type": "XX", "spot": 100, "strike": 100, "years": 1, "premium": 10, "rate": 0.05, "dividend_yield": 0.0},
        {"option_type": "CE", "spot": 100, "strike": 100, "years": 1, "premium": 0, "rate": 0.05, "dividend_yield": 0.0},
        {"option_type": "CE", "spot": 100, "strike": 100, "years": 1, "premium": 101, "rate": 0.05, "dividend_yield": 0.0},
        {"option_type": "PE", "spot": 100, "strike": 100, "years": 0, "premium": 5, "rate": 0.05, "dividend_yield": 0.0},
    ],
)
def test_model_iv_rejects_invalid_or_out_of_bounds_inputs(kwargs):
    with pytest.raises(ValueError):
        implied_volatility(**kwargs)


def test_model_iv_worker_returns_per_contract_validation_without_losing_valid_rows():
    premium = black_scholes_price("CE", 22000, 22000, 14 / 365, 0.21, 0.065, 0.01)
    result = run_model_iv({
        "risk_free_rate": 0.065,
        "dividend_yield": 0.01,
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
    with pytest.raises(ValueError, match="dividend_yield"):
        run_model_iv({"risk_free_rate": 0.05, "contracts": [{"option_type": "CE"}]})
    with pytest.raises(ValueError, match="between 1 and 256"):
        run_model_iv({"risk_free_rate": 0.05, "dividend_yield": 0.0, "contracts": []})


def test_model_iv_handler_runs_inside_spawned_analytics_worker():
    import time

    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    premium = black_scholes_price("PE", 22000, 22000, 9 / 365, 0.19, 0.065, 0.0)
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "app.analytics.model_iv_worker:run_model_iv",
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
            "dividend_yield": 0.0,
            "contracts": [{
                "option_type": "PE",
                "spot": 22000,
                "strike": 22000,
                "years_to_expiry": 9 / 365,
                "premium": premium,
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
        assert results[0]["value"]["succeeded"] == 1
        assert results[0]["value"]["results"][0]["implied_volatility"] == pytest.approx(0.19, abs=1e-6)
    finally:
        supervisor.stop()



def test_model_iv_benchmark_harness_smoke_accounts_for_all_contracts():
    from scripts.benchmark_model_iv import run

    report = run(repeats=1, batch_sizes=[1, 32, 128, 256])

    assert report["classification"] == "MODEL_IV_HANDLER_BENCHMARK_NOT_PROCESS_OR_PRODUCTION_CERTIFICATION"
    assert report["acceptance"]["all_rows_accounted"] is True
    assert report["acceptance"]["all_contracts_solved"] is True
    assert report["acceptance"]["all_memory_passes_accounted_and_solved"] is True
    assert report["acceptance"]["production_latency_certified"] is False
    assert [item["batch_size"] for item in report["measurements"]] == [1, 32, 128, 256]
    assert all(item["memory_passes"] == 1 for item in report["measurements"])



def test_model_iv_spawned_process_benchmark_accounts_for_all_jobs():
    from scripts.benchmark_model_iv_process import run

    report = run(repeats=1, batch_sizes=[1], timeout_seconds=10.0)

    assert report["classification"] == (
        "MODEL_IV_SPAWNED_PROCESS_BENCHMARK_NOT_CGROUP_OR_PRODUCTION_CERTIFICATION"
    )
    assert report["jobs"] == {
        "accepted": 1,
        "successful": 1,
        "failed": 0,
        "unknown": 0,
        "accounting_complete": True,
    }
    assert report["acceptance"]["all_repeats_solved"] is True
    assert report["acceptance"]["production_isolation_certified"] is False
    assert report["measurements"][0]["all_repeats_solved"] is True


def test_model_iv_spawned_process_benchmark_rejects_invalid_controls():
    from scripts.benchmark_model_iv_process import run

    with pytest.raises(ValueError, match="repeats"):
        run(repeats=0, batch_sizes=[1])
    with pytest.raises(ValueError, match="batch_sizes"):
        run(repeats=1, batch_sizes=[1, 1])
    with pytest.raises(ValueError, match="timeout_seconds"):
        run(repeats=1, batch_sizes=[1], timeout_seconds=float("inf"))



def test_model_iv_benchmark_rejects_out_of_range_or_duplicate_batch_sizes():
    from scripts.benchmark_model_iv import run

    with pytest.raises(ValueError):
        run(repeats=1, batch_sizes=[0])
    with pytest.raises(ValueError):
        run(repeats=1, batch_sizes=[32, 32])



@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_model_iv_prices_are_strictly_increasing_with_volatility(option_type):
    low = black_scholes_price(option_type, 25000, 25200, 30 / 365, 0.12, 0.065, 0.01)
    high = black_scholes_price(option_type, 25000, 25200, 30 / 365, 0.32, 0.065, 0.01)
    assert high > low > 0


def test_model_iv_put_call_parity_with_continuous_carry():
    spot, strike, years, rate, dividend_yield, volatility = (
        25000, 25100, 28 / 365, 0.065, 0.012, 0.24
    )
    call = black_scholes_price(
        "CE", spot, strike, years, volatility, rate, dividend_yield
    )
    put = black_scholes_price(
        "PE", spot, strike, years, volatility, rate, dividend_yield
    )
    discounted_forward = (
        spot * math.exp(-dividend_yield * years)
        - strike * __import__("math").exp(-rate * years)
    )
    assert call - put == pytest.approx(discounted_forward, abs=1e-9)


@pytest.mark.parametrize(
    ("option_type", "strike"),
    [("CE", 24600), ("CE", 25400), ("PE", 24600), ("PE", 25400)],
)
def test_model_iv_recovers_volatility_across_moneyness(option_type, strike):
    spot, years, volatility, rate, dividend_yield = (
        25000, 17 / 365, 0.275, 0.065, 0.01
    )
    premium = black_scholes_price(
        option_type, spot, strike, years, volatility, rate, dividend_yield
    )
    result = implied_volatility(
        option_type, spot, strike, years, premium, rate, dividend_yield
    )
    assert result.volatility == pytest.approx(volatility, abs=2e-6)
    assert result.absolute_price_error <= 1e-8



@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_model_iv_rejects_premium_beyond_configured_volatility_bracket(option_type):
    premium = black_scholes_price(
        option_type, 25000, 25000, 30 / 365, 5.5, 0.065, 0.01
    )
    with pytest.raises(ValueError, match="configured volatility search bracket"):
        implied_volatility(
            option_type, 25000, 25000, 30 / 365, premium, 0.065, 0.01,
            max_volatility=5.0,
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"tolerance": 0},
        {"tolerance": float("nan")},
        {"tolerance": True},
        {"max_iterations": 0},
        {"max_iterations": True},
        {"max_volatility": 0},
    ],
)
def test_model_iv_rejects_invalid_solver_controls(kwargs):
    premium = black_scholes_price("CE", 25000, 25000, 14 / 365, 0.2, 0.05, 0.0)
    with pytest.raises(ValueError):
        implied_volatility(
            "CE", 25000, 25000, 14 / 365, premium, 0.05, 0.0, **kwargs
        )


@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_model_iv_round_trip_with_negative_rates_and_positive_carry(option_type):
    spot, strike, years, volatility, rate, dividend_yield = (
        25000, 24900, 45 / 365, 0.31, -0.005, 0.025
    )
    premium = black_scholes_price(
        option_type, spot, strike, years, volatility, rate, dividend_yield
    )
    result = implied_volatility(
        option_type, spot, strike, years, premium, rate, dividend_yield
    )
    assert result.volatility == pytest.approx(volatility, abs=2e-6)
    assert result.absolute_price_error <= 1e-8


@pytest.mark.parametrize(
    ("option_type", "spot", "strike"),
    [("CE", 100, 400), ("PE", 400, 100)],
)
def test_model_iv_preserves_positive_deep_out_of_money_tail_prices(option_type, spot, strike):
    # erf-based 0.5 * (1 + erf(x)) loses the small negative-tail probability
    # to cancellation for these valid, deeply OTM European contracts.
    price = black_scholes_price(
        option_type, spot, strike, 1.0, 0.2, 0.01, 0.0
    )
    assert math.isfinite(price)
    assert price > 0.0



def test_model_iv_uses_stable_log_moneyness_for_extreme_finite_ratio():
    price = black_scholes_price(
        "CE", 1e308, 1e-308, 1.0, 0.2, 0.0, 0.0
    )
    assert math.isfinite(price)
    assert price == pytest.approx(1e308, rel=1e-12)


@pytest.mark.parametrize("function", [black_scholes_price, implied_volatility])
def test_model_iv_rejects_discount_factor_overflow(function):
    with pytest.raises(ValueError, match="discounted spot or strike"):
        if function is black_scholes_price:
            function("CE", 100, 100, 1.0, 0.2, -1000.0, 0.0)
        else:
            function("CE", 100, 100, 1.0, 10.0, -1000.0, 0.0)



@pytest.mark.parametrize("option_type", ["CE", "PE"])
@pytest.mark.parametrize("premium", [100.0, 100.000001])
def test_model_iv_rejects_premium_at_or_above_strict_upper_bound(option_type, premium):
    with pytest.raises(ValueError, match="no-arbitrage bounds"):
        implied_volatility(
            option_type, 100.0, 100.0, 1.0, premium, 0.0, 0.0
        )


@pytest.mark.parametrize("function", [black_scholes_price, implied_volatility])
def test_model_iv_normalizes_unrepresentable_integer_inputs_to_value_error(function):
    with pytest.raises(ValueError):
        if function is black_scholes_price:
            function("CE", 10**1000, 100.0, 1.0, 0.2, 0.0, 0.0)
        else:
            function("CE", 100.0, 100.0, 1.0, 10.0, 10**1000, 0.0)



@pytest.mark.parametrize("field", ["risk_free_rate", "dividend_yield"])
def test_model_iv_worker_rejects_unrepresentable_top_level_rate_as_value_error(field):
    payload = {
        "risk_free_rate": 0.05,
        "dividend_yield": 0.0,
        "contracts": [{"option_type": "CE", "spot": 100, "strike": 100,
                       "years_to_expiry": 1, "premium": 10}],
    }
    payload[field] = 10**1000
    with pytest.raises(ValueError, match="finite and numeric"):
        run_model_iv(payload)


def test_model_iv_worker_classifies_unrepresentable_contract_number_as_row_error():
    result = run_model_iv({
        "risk_free_rate": 0.05,
        "dividend_yield": 0.0,
        "contracts": [
            {"option_type": "CE", "spot": 10**1000, "strike": 100,
             "years_to_expiry": 1, "premium": 10}
        ],
    })
    assert result["accepted"] == 1
    assert result["succeeded"] == 0
    assert result["failed"] == 1
    assert result["results"][0]["status"] == "invalid"



@pytest.mark.parametrize("option_type", ["CE", "PE"])
def test_model_iv_raises_when_iteration_budget_cannot_meet_price_tolerance(option_type):
    premium = black_scholes_price(
        option_type, 25000, 25000, 21 / 365, 0.235, 0.065, 0.01
    )
    with pytest.raises(ArithmeticError, match="did not converge within tolerance"):
        implied_volatility(
            option_type, 25000, 25000, 21 / 365, premium, 0.065, 0.01,
            max_iterations=1, tolerance=1e-12,
        )


def test_model_iv_worker_keeps_row_accounting_after_extreme_numeric_row():
    result = run_model_iv({
        "risk_free_rate": 0.05,
        "dividend_yield": 0.0,
        "contracts": [
            {"option_type": "CE", "spot": 10**1000, "strike": 100,
             "years_to_expiry": 1, "premium": 10},
            {"option_type": "CE", "spot": 100, "strike": 100,
             "years_to_expiry": 1, "premium": 10},
        ],
    })
    assert result["accepted"] == 2
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert [row["index"] for row in result["results"]] == [0, 1]
    assert [row["status"] for row in result["results"]] == ["invalid", "ok"]


def test_model_iv_spawned_process_benchmark_reports_unknown_timeout_accounting(monkeypatch):
    import scripts.benchmark_model_iv_process as benchmark

    class NoResultSupervisor:
        def __init__(self, *args, **kwargs):
            self.stopped = False

        def start(self):
            return True

        def submit(self, payload):
            return "job-timeout"

        def poll_results(self, limit=16):
            return []

        def stop(self, timeout=3.0):
            self.stopped = True

    monkeypatch.setattr(benchmark, "IsolatedAnalyticsProcessSupervisor", NoResultSupervisor)
    report = benchmark.run(repeats=1, batch_sizes=[1], timeout_seconds=0.001)

    assert report["jobs"] == {
        "accepted": 1,
        "successful": 0,
        "failed": 0,
        "unknown": 1,
        "accounting_complete": True,
    }
    assert report["acceptance"]["all_repeats_solved"] is False
    assert report["errors"]




def test_model_iv_worker_preserves_order_and_complete_accounting_for_mixed_batch():
    ce_premium = black_scholes_price("CE", 22000, 22100, 12 / 365, 0.22, 0.06, 0.01)
    pe_premium = black_scholes_price("PE", 22000, 21900, 12 / 365, 0.18, 0.06, 0.01)
    result = run_model_iv({
        "risk_free_rate": 0.06,
        "dividend_yield": 0.01,
        "contracts": [
            {
                "option_type": "CE", "spot": 22000, "strike": 22100,
                "years_to_expiry": 12 / 365, "premium": ce_premium,
            },
            "not-a-contract-object",
            {
                "option_type": "PE", "spot": 22000, "strike": 21900,
                "years_to_expiry": 12 / 365, "premium": -1,
            },
            {
                "option_type": "PE", "spot": 22000, "strike": 21900,
                "years_to_expiry": 12 / 365, "premium": pe_premium,
            },
        ],
    })

    assert result["accepted"] == 4
    assert result["succeeded"] == 2
    assert result["failed"] == 2
    assert result["succeeded"] + result["failed"] == result["accepted"]
    assert [row["index"] for row in result["results"]] == [0, 1, 2, 3]
    assert [row["status"] for row in result["results"]] == ["ok", "invalid", "invalid", "ok"]
    assert result["results"][0]["implied_volatility"] == pytest.approx(0.22, abs=1e-6)
    assert result["results"][3]["implied_volatility"] == pytest.approx(0.18, abs=1e-6)
    assert all(
        len(row["error"]) <= 160
        for row in result["results"]
        if row["status"] == "invalid"
    )


def test_model_iv_replay_is_deterministic_and_does_not_mutate_input_snapshot():
    import copy

    premium_ce = black_scholes_price("CE", 22000, 22100, 8 / 365, 0.24, 0.065, 0.012)
    premium_pe = black_scholes_price("PE", 22000, 21900, 8 / 365, 0.17, 0.065, 0.012)
    snapshot = {
        "risk_free_rate": 0.065,
        "dividend_yield": 0.012,
        "contracts": [
            {
                "option_type": "CE", "spot": 22000, "strike": 22100,
                "years_to_expiry": 8 / 365, "premium": premium_ce,
                "provider_sequence_number": 101,
            },
            {
                "option_type": "PE", "spot": 22000, "strike": 21900,
                "years_to_expiry": 8 / 365, "premium": premium_pe,
                "provider_sequence_number": 102,
            },
        ],
    }
    original = copy.deepcopy(snapshot)

    first = run_model_iv(snapshot)
    second = run_model_iv(snapshot)

    assert snapshot == original
    assert first == second
    assert first["accepted"] == first["succeeded"] == 2
    assert first["failed"] == 0
    assert [row["index"] for row in first["results"]] == [0, 1]
    assert [row["implied_volatility"] for row in first["results"]] == pytest.approx(
        [0.24, 0.17], abs=1e-6
    )



@pytest.mark.parametrize(
    ("option_type", "expected_price"),
    [
        ("CE", 10.450583572185565),
        ("PE", 5.573526022256971),
    ],
)
def test_model_iv_matches_independent_zero_carry_reference_prices(option_type, expected_price):
    # Canonical European Black-Scholes reference case:
    # S=K=100, T=1 year, sigma=20%, continuously compounded r=5%, q=0.
    # Fixed values prevent a pricing/IV round-trip from hiding a shared defect.
    actual = black_scholes_price(
        option_type, 100.0, 100.0, 1.0, 0.20, 0.05, 0.0
    )
    assert actual == pytest.approx(expected_price, abs=1e-10)


@pytest.mark.parametrize(
    ("option_type", "reference_premium"),
    [
        ("CE", 10.450583572185565),
        ("PE", 5.573526022256971),
    ],
)
def test_model_iv_inverts_independent_reference_premium(option_type, reference_premium):
    solved = implied_volatility(
        option_type, 100.0, 100.0, 1.0, reference_premium, 0.05, 0.0
    )
    assert solved.volatility == pytest.approx(0.20, abs=1e-8)
    assert solved.absolute_price_error <= 1e-8



@pytest.mark.parametrize(
    ("option_type", "expected_price"),
    [
        ("CE", 5.434808488926656),
        ("PE", 9.102863704222130),
    ],
)
def test_model_iv_matches_independent_continuous_dividend_reference_prices(
    option_type, expected_price
):
    # Fixed European reference with non-zero continuous dividend yield:
    # S=100, K=105, T=0.5, sigma=25%, r=4%, q=1.5%.
    actual = black_scholes_price(
        option_type, 100.0, 105.0, 0.5, 0.25, 0.04, 0.015
    )
    assert actual == pytest.approx(expected_price, abs=1e-10)



@pytest.mark.parametrize("field", ["spot", "strike", "years_to_expiry", "premium"])
@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf"), True])
def test_model_iv_worker_classifies_non_finite_and_boolean_contract_values_per_row(field, bad_value):
    valid_premium = black_scholes_price("CE", 100.0, 100.0, 1.0, 0.2, 0.05, 0.0)
    invalid_row = {
        "option_type": "CE",
        "spot": 100.0,
        "strike": 100.0,
        "years_to_expiry": 1.0,
        "premium": valid_premium,
    }
    invalid_row[field] = bad_value
    result = run_model_iv({
        "risk_free_rate": 0.05,
        "dividend_yield": 0.0,
        "contracts": [
            invalid_row,
            {
                "option_type": "CE",
                "spot": 100.0,
                "strike": 100.0,
                "years_to_expiry": 1.0,
                "premium": valid_premium,
            },
        ],
    })

    assert result["accepted"] == 2
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert result["succeeded"] + result["failed"] == result["accepted"]
    assert [row["index"] for row in result["results"]] == [0, 1]
    assert [row["status"] for row in result["results"]] == ["invalid", "ok"]
    assert len(result["results"][0]["error"]) <= 160


@pytest.mark.parametrize("field", ["risk_free_rate", "dividend_yield"])
@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf"), True])
def test_model_iv_worker_rejects_non_finite_or_boolean_top_level_rates(field, bad_value):
    payload = {
        "risk_free_rate": 0.05,
        "dividend_yield": 0.0,
        "contracts": [{
            "option_type": "CE",
            "spot": 100.0,
            "strike": 100.0,
            "years_to_expiry": 1.0,
            "premium": 10.0,
        }],
    }
    payload[field] = bad_value

    with pytest.raises(ValueError, match=f"{field} must be numeric"):
        run_model_iv(payload)



def test_model_iv_round_trip_stress_grid_across_moneyness_expiry_carry_and_volatility():
    # Deterministic numerical matrix: exercise both option sides, ITM/ATM/OTM,
    # short and medium maturities, negative/positive rates, carry and a wide
    # but bounded volatility range. This is a calculation contract test, not
    # a claim about exchange-specific expiry/day-count conventions.
    cases = 0
    for option_type in ("CE", "PE"):
        for strike_ratio in (0.97, 1.0, 1.03):
            for years in (7 / 365, 30 / 365, 0.5):
                for volatility in (0.15, 0.30, 0.60):
                    for rate, dividend_yield in ((-0.005, 0.0), (0.05, 0.015)):
                        spot = 25000.0
                        strike = spot * strike_ratio
                        premium = black_scholes_price(
                            option_type, spot, strike, years, volatility,
                            rate, dividend_yield,
                        )
                        solved = implied_volatility(
                            option_type, spot, strike, years, premium,
                            rate, dividend_yield,
                        )
                        assert solved.volatility == pytest.approx(volatility, abs=3e-6), (
                            option_type, strike_ratio, years, volatility,
                            rate, dividend_yield, premium, solved,
                        )
                        assert solved.absolute_price_error <= 1e-8
                        cases += 1
    assert cases == 108


def test_model_iv_worker_accepts_maximum_contract_batch_and_preserves_row_accounting():
    contracts = []
    expected_volatilities = []
    for index in range(256):
        option_type = "CE" if index % 2 == 0 else "PE"
        volatility = 0.12 + (index % 25) * 0.01
        strike = 25000.0 + ((index % 7) - 3) * 100.0
        premium = black_scholes_price(
            option_type, 25000.0, strike, 21 / 365,
            volatility, 0.05, 0.01,
        )
        contracts.append({
            "option_type": option_type,
            "spot": 25000.0,
            "strike": strike,
            "years_to_expiry": 21 / 365,
            "premium": premium,
        })
        expected_volatilities.append(volatility)

    result = run_model_iv({
        "risk_free_rate": 0.05,
        "dividend_yield": 0.01,
        "contracts": contracts,
    })

    assert result["accepted"] == 256
    assert result["succeeded"] == 256
    assert result["failed"] == 0
    assert len(result["results"]) == 256
    assert [row["index"] for row in result["results"]] == list(range(256))
    assert [row["implied_volatility"] for row in result["results"]] == pytest.approx(
        expected_volatilities, abs=3e-6
    )


def test_model_iv_worker_rejects_contract_batch_above_hard_limit():
    with pytest.raises(ValueError, match="between 1 and 256"):
        run_model_iv({
            "risk_free_rate": 0.05,
            "dividend_yield": 0.0,
            "contracts": [
                {"option_type": "CE", "spot": 100, "strike": 100,
                 "years_to_expiry": 1, "premium": 10}
                for _ in range(257)
            ],
        })



def test_model_iv_worker_preserves_contract_identity_and_source_timestamp():
    premium = black_scholes_price("CE", 22000, 22000, 14 / 365, 0.21, 0.065, 0.01)
    result = run_model_iv({
        "risk_free_rate": 0.065,
        "dividend_yield": 0.01,
        "contracts": [{
            "contract_id": "NIFTY-22000-CE",
            "source_timestamp_ns": 1_800_000_000_000_000_000,
            "option_type": "CE",
            "spot": 22000,
            "strike": 22000,
            "years_to_expiry": 14 / 365,
            "premium": premium,
        }],
    })
    row = result["results"][0]
    assert result["schema"] == "analytics-model-iv-result-v1"
    assert row["contract_id"] == "NIFTY-22000-CE"
    assert row["source_timestamp_ns"] == 1_800_000_000_000_000_000
    assert row["implied_volatility"] == pytest.approx(0.21, abs=1e-6)


def test_model_iv_worker_rejects_duplicate_identity_and_invalid_source_timestamp():
    base = {
        "contract_id": "BANKNIFTY-50000-PE",
        "option_type": "PE",
        "spot": 50000,
        "strike": 50000,
        "years_to_expiry": 7 / 365,
        "premium": black_scholes_price("PE", 50000, 50000, 7 / 365, 0.2, 0.06, 0.0),
    }
    duplicate = run_model_iv({
        "risk_free_rate": 0.06,
        "dividend_yield": 0.0,
        "contracts": [dict(base), dict(base)],
    })
    assert duplicate["succeeded"] == 1
    assert duplicate["failed"] == 1
    assert "duplicate contract_id" in duplicate["results"][1]["error"]

    invalid_timestamp = run_model_iv({
        "risk_free_rate": 0.06,
        "dividend_yield": 0.0,
        "contracts": [{**base, "source_timestamp_ns": True}],
    })
    assert invalid_timestamp["succeeded"] == 0
    assert invalid_timestamp["failed"] == 1
    assert "source_timestamp_ns" in invalid_timestamp["results"][0]["error"]



def test_model_iv_worker_preserves_validated_provenance_on_invalid_rows():
    premium_ce = black_scholes_price("CE", 22000, 22000, 14 / 365, 0.21, 0.065, 0.01)
    premium_pe = black_scholes_price("PE", 22000, 22100, 14 / 365, 0.22, 0.065, 0.01)
    invalid_contract = {
        "contract_id": "NIFTY-22000-CE",
        "source_timestamp_ns": 1_800_000_000_000_000_321,
        "option_type": "CE",
        "spot": 22000,
        "strike": 22000,
        "years_to_expiry": 14 / 365,
        "premium": -1.0,
    }
    valid_contract = {
        "contract_id": "NIFTY-22100-PE",
        "source_timestamp_ns": 1_800_000_000_000_000_654,
        "option_type": "PE",
        "spot": 22000,
        "strike": 22100,
        "years_to_expiry": 14 / 365,
        "premium": premium_pe,
    }
    result = run_model_iv({
        "risk_free_rate": 0.065,
        "dividend_yield": 0.01,
        "contracts": [invalid_contract, valid_contract, dict(invalid_contract)],
    })

    invalid, valid, duplicate = result["results"]
    assert result["accepted"] == 3
    assert result["succeeded"] == 1
    assert result["failed"] == 2
    assert invalid["status"] == "invalid"
    assert invalid["contract_id"] == invalid_contract["contract_id"]
    assert invalid["source_timestamp_ns"] == invalid_contract["source_timestamp_ns"]
    assert valid["status"] == "ok"
    assert valid["contract_id"] == valid_contract["contract_id"]
    assert valid["source_timestamp_ns"] == valid_contract["source_timestamp_ns"]
    assert duplicate["status"] == "invalid"
    assert duplicate["contract_id"] == invalid_contract["contract_id"]
    assert duplicate["source_timestamp_ns"] == invalid_contract["source_timestamp_ns"]
    assert result["succeeded"] + result["failed"] == result["accepted"]

def test_model_iv_worker_does_not_echo_unvalidated_provenance_on_invalid_rows():
    result = run_model_iv({
        "risk_free_rate": 0.065,
        "dividend_yield": 0.01,
        "contracts": [{
            "contract_id": "   ",
            "source_timestamp_ns": True,
            "option_type": "CE",
            "spot": 22000,
            "strike": 22000,
            "years_to_expiry": 14 / 365,
            "premium": 100,
        }],
    })
    row = result["results"][0]
    assert row["status"] == "invalid"
    assert "contract_id" not in row
    assert "source_timestamp_ns" not in row
