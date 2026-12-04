from datetime import datetime, timezone

from app.analytics.shared_runner_consumer import (
    AnalyticsResult,
    BoundedAnalyticsResultStore,
    SharedRunnerAnalyticsPreparer,
    calculate_analytics_job,
)
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType


def _spot(symbol="NIFTY", timestamp_ns=1_800_000_000_000_000_000, ltp=25050.0):
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDEX", "999"),
        symbol=symbol,
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=timestamp_ns,
        ltp=ltp,
    )


def _option(timestamp_ns=1_800_000_000_000_000_000, *, bid=249.0, ask=251.0, ltp=250.0):
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "OPTIDX", "12345"),
        symbol="NIFTY27JAN25000CE",
        instrument_type=InstrumentType.OPTION,
        timestamp_ns=timestamp_ns,
        underlying="NIFTY",
        expiry="2027-01-28",
        strike=25000.0,
        option_type=OptionType.CALL,
        ltp=ltp,
        bid=bid,
        ask=ask,
    )


def test_preparer_pairs_latest_spot_and_option_without_age_cutoff():
    preparer = SharedRunnerAnalyticsPreparer(
        option_price_source="mid", risk_free_rate=0.065
    )
    assert preparer(_spot(timestamp_ns=1_700_000_000_000_000_000)) is None
    job = preparer(_option(timestamp_ns=1_800_000_000_000_000_000))
    assert job is not None
    assert job.pricing_input.option_price == 250.0
    assert job.spot_timestamp_ns == 1_700_000_000_000_000_000
    assert job.option_timestamp_ns == 1_800_000_000_000_000_000
    assert job.pricing_input.risk_free_rate == 0.065


def test_preparer_skips_option_until_matching_spot_arrives():
    preparer = SharedRunnerAnalyticsPreparer(
        option_price_source="ltp", risk_free_rate=0.065
    )
    assert preparer(_option()) is None
    assert preparer(_spot(symbol="BANKNIFTY")) is None
    assert preparer(_option()) is None
    assert preparer(_spot()) is None
    job = preparer(_option(timestamp_ns=1_800_000_000_000_000_000))
    assert job is not None
    assert job.underlying == "NIFTY"


def test_preparer_rejects_missing_mid_quote_and_nonpositive_ltp():
    preparer = SharedRunnerAnalyticsPreparer(
        option_price_source="mid", risk_free_rate=0.065
    )
    preparer(_spot())
    assert preparer(_option(bid=None, ask=None)) is None
    ltp_preparer = SharedRunnerAnalyticsPreparer(
        option_price_source="ltp", risk_free_rate=0.065
    )
    ltp_preparer(_spot())
    assert ltp_preparer(_option(ltp=0.0)) is None


def test_worker_calculates_result_with_source_timestamps():
    preparer = SharedRunnerAnalyticsPreparer(
        option_price_source="mid", risk_free_rate=0.065
    )
    preparer(_spot())
    job = preparer(_option())
    result = calculate_analytics_job(job)
    assert result.underlying == "NIFTY"
    assert result.option_timestamp_ns == job.option_timestamp_ns
    assert result.spot_timestamp_ns == job.spot_timestamp_ns
    assert result.analytics.implied_volatility > 0


def _result(timestamp_ns, strike=25000.0):
    from app.analytics.option_pricing import OptionAnalytics
    analytics = OptionAnalytics(
        option_type="CE", spot=25050.0, strike=strike, expiry="2027-01-28",
        time_to_expiry_years=0.1, market_price=250.0, model_price=250.0,
        implied_volatility=0.2, delta=0.5, gamma=0.01, theta_annual=-1.0,
        theta_per_day=-1.0 / 365.0, vega_per_vol_point=10.0,
        rho_per_rate_point=2.0,
    )
    return AnalyticsResult(
        underlying="NIFTY", expiry="2027-01-28", strike=strike,
        option_type="CE", option_timestamp_ns=timestamp_ns,
        spot_timestamp_ns=timestamp_ns, analytics=analytics,
    )


def test_result_store_is_bounded_and_rejects_older_overwrite():
    store = BoundedAnalyticsResultStore(max_entries=1)
    newest = _result(200)
    store.put(newest)
    store.put(_result(100))
    assert store.get("NIFTY", "2027-01-28", 25000.0, "CE") == newest
    store.put(_result(300, strike=25100.0))
    assert store.snapshot() == {"entries": 1, "capacity": 1}
    assert store.get("NIFTY", "2027-01-28", 25000.0, "CE") is None


def test_preparer_rejects_nonfinite_or_boolean_rates():
    import pytest

    with pytest.raises(ValueError, match="risk_free_rate"):
        SharedRunnerAnalyticsPreparer(option_price_source="ltp", risk_free_rate=float("nan"))
    with pytest.raises(ValueError, match="dividend_yield"):
        SharedRunnerAnalyticsPreparer(
            option_price_source="ltp", risk_free_rate=0.065, dividend_yield=True
        )
