from datetime import datetime, timezone

from app.analytics.shared_runner_consumer import (
    BoundedAnalyticsResultStore,
    SharedRunnerAnalyticsPreparer,
    calculate_analytics_job,
)
from app.market_data.contracts import (
    InstrumentKey,
    InstrumentType,
    MarketDataRecord,
    OptionType,
)


def _ns(value: str) -> int:
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1_000_000_000)


def _spot(*, timestamp: str, ltp: float = 25000.0) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDEX", "NIFTY"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=_ns(timestamp),
        ltp=ltp,
    )


def _option(
    *,
    timestamp: str = "2026-12-04T04:00:01",
    ltp: float = 300.0,
    bid: float | None = 299.0,
    ask: float | None = 301.0,
    expiry: str = "2027-01-28",
) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "OPTIDX", "NIFTY-25000-CE"),
        symbol="NIFTY27JAN25000CE",
        instrument_type=InstrumentType.OPTION,
        timestamp_ns=_ns(timestamp),
        ltp=ltp,
        bid=bid,
        ask=ask,
        underlying="NIFTY",
        expiry=expiry,
        strike=25000.0,
        option_type=OptionType.CALL,
    )


def test_preparer_pairs_option_with_latest_spot_and_preserves_both_timestamps():
    preparer = SharedRunnerAnalyticsPreparer(option_price_source="ltp", risk_free_rate=0.065)
    first_spot = _spot(timestamp="2026-12-04T04:00:00", ltp=24990.0)
    latest_spot = _spot(timestamp="2026-12-04T04:00:02", ltp=25010.0)

    assert preparer(first_spot) is None
    assert preparer(latest_spot) is None
    # An older delayed spot frame must not replace the latest cached observation.
    assert preparer(first_spot) is None

    job = preparer(_option())
    assert job is not None
    assert job.pricing_input.spot == 25010.0
    assert job.option_timestamp_ns == _ns("2026-12-04T04:00:01")
    assert job.spot_timestamp_ns == _ns("2026-12-04T04:00:02")
    assert job.price_source == "ltp"


def test_preparer_skips_option_until_matching_spot_arrives_without_age_cutoff():
    preparer = SharedRunnerAnalyticsPreparer(option_price_source="ltp", risk_free_rate=0.065)
    assert preparer(_option()) is None
    # The old spot is intentionally accepted: no hidden short freshness window.
    preparer(_spot(timestamp="2026-12-03T04:00:00"))
    job = preparer(_option(timestamp="2026-12-04T04:00:01"))
    assert job is not None
    assert job.spot_timestamp_ns == _ns("2026-12-03T04:00:00")


def test_midpoint_policy_requires_a_valid_executable_quote():
    preparer = SharedRunnerAnalyticsPreparer(option_price_source="mid", risk_free_rate=0.065)
    preparer(_spot(timestamp="2026-12-04T04:00:00"))
    assert preparer(_option(bid=None, ask=None)) is None
    job = preparer(_option(bid=298.0, ask=302.0))
    assert job is not None
    assert job.pricing_input.option_price == 300.0


def test_malformed_option_observation_is_skipped_not_raised_into_retry_lane():
    preparer = SharedRunnerAnalyticsPreparer(option_price_source="ltp", risk_free_rate=0.065)
    preparer(_spot(timestamp="2026-12-04T04:00:00"))
    assert preparer(_option(expiry="not-an-expiry")) is None


def test_result_store_is_bounded_and_keeps_newest_observation():
    preparer = SharedRunnerAnalyticsPreparer(option_price_source="ltp", risk_free_rate=0.065)
    preparer(_spot(timestamp="2026-12-04T04:00:00"))
    job = preparer(_option())
    assert job is not None
    result = calculate_analytics_job(job)
    store = BoundedAnalyticsResultStore(max_entries=1)
    store.put(result)
    assert store.get("nifty", "2027-01-28", 25000.0, "CE") == result
    assert store.snapshot() == {"entries": 1, "capacity": 1}
