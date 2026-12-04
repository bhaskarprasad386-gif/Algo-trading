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



def test_real_process_lane_delivers_analytics_result_to_parent_store():
    from time import monotonic, sleep

    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub

    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=2)
    hub = SharedIndexConsumerHub(default_capacity=4, analytics_executor=pool)
    preparer = SharedRunnerAnalyticsPreparer(
        option_price_source="ltp",
        risk_free_rate=0.065,
    )
    store = BoundedAnalyticsResultStore(max_entries=8)
    try:
        hub.register(
            "model-iv-integration",
            calculate_analytics_job,
            process_isolated=True,
            prepare_callback=preparer,
            result_callback=store.put,
        )
        hub.start()
        assert hub.publish(_spot(timestamp="2026-12-04T04:00:00")) == {
            "model-iv-integration": True
        }
        assert hub.publish(_option()) == {"model-iv-integration": True}

        deadline = monotonic() + 8.0
        result = None
        while monotonic() < deadline:
            result = store.get("NIFTY", "2027-01-28", 25000.0, "CE")
            if result is not None:
                break
            sleep(0.02)

        assert result is not None
        assert result.analytics.implied_volatility > 0
        assert result.price_source == "ltp"
        state = hub.snapshot()["consumers"]["model-iv-integration"]
        assert state["analytics_submitted"] == 1
        assert state["analytics_results_delivered"] == 1
        assert state["analytics_last_duration_ns"] > 0
        assert state["analytics_max_duration_ns"] >= state["analytics_last_duration_ns"]
        assert state["analytics_average_duration_ns"] > 0
        assert state["processed"] == 2
    finally:
        assert hub.stop(timeout=3.0, drain=False)
        pool.shutdown()


def _delayed_readonly_analytics_work(record):
    from time import sleep

    sleep(0.025)
    return {"sequence": record["sequence"], "calculated": True}


def test_heavy_analytics_backlog_does_not_delay_fast_peer_or_publish_path():
    from threading import Event
    from time import monotonic

    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub

    count = 64
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(default_capacity=count + 8, analytics_executor=pool)
    fast_done = Event()
    fast_seen = []
    try:
        def fast_consumer(record):
            fast_seen.append(record["sequence"])
            if len(fast_seen) == count:
                fast_done.set()

        hub.register(
            "heavy-analytics",
            _delayed_readonly_analytics_work,
            capacity=count + 8,
            process_isolated=True,
        )
        hub.register("scanner-like-fast-peer", fast_consumer, capacity=count + 8)
        hub.start()

        started = monotonic()
        for sequence in range(count):
            accepted = hub.publish({"sequence": sequence})
            assert accepted == {
                "heavy-analytics": True,
                "scanner-like-fast-peer": True,
            }
        publish_elapsed = monotonic() - started

        # Heavy process work takes materially longer than publishing this
        # bounded burst. This threshold is intentionally generous for CI.
        assert publish_elapsed < 0.75
        assert fast_done.wait(3.0)
        assert fast_seen == list(range(count))

        snapshot = hub.snapshot()["consumers"]
        assert snapshot["scanner-like-fast-peer"]["processed"] == count
        assert snapshot["heavy-analytics"]["process_isolated"] is True
        assert snapshot["heavy-analytics"]["queue_capacity"] == count + 8
    finally:
        assert hub.stop(timeout=3.0, drain=False)
        pool.shutdown()


def _slow_shared_analytics_work(record):
    from time import sleep

    sleep(0.2)
    return {"consumer": record["consumer"], "done": True}


def test_two_analytics_lanes_retry_bounded_pool_saturation_without_losing_records():
    from threading import Event
    from time import monotonic, sleep

    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub

    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    hub = SharedIndexConsumerHub(default_capacity=2, analytics_executor=pool)
    completed = {"first": Event(), "second": Event()}
    received = []
    try:
        for name in ("first", "second"):
            def deliver(result, lane=name):
                received.append(result)
                completed[lane].set()

            hub.register(
                name,
                _slow_shared_analytics_work,
                process_isolated=True,
                result_callback=deliver,
            )
        hub.start()
        assert hub.publish({"consumer": "shared"}) == {
            "first": True,
            "second": True,
        }

        assert completed["first"].wait(5.0)
        assert completed["second"].wait(5.0)
        deadline = monotonic() + 2.0
        while monotonic() < deadline and pool.snapshot()["in_flight"]:
            sleep(0.01)

        assert len(received) == 2
        assert pool.snapshot()["submitted"] == 2
        assert pool.snapshot()["completed"] == 2
        assert pool.snapshot()["rejected"] >= 1
        states = hub.snapshot()["consumers"]
        assert states["first"]["processed"] == 1
        assert states["second"]["processed"] == 1
        assert states["first"]["retry_pending"] is False
        assert states["second"]["retry_pending"] is False
    finally:
        assert hub.stop(timeout=3.0, drain=False)
        pool.shutdown()


def test_result_store_ignores_late_result_for_older_option_tick():
    preparer = SharedRunnerAnalyticsPreparer(option_price_source="ltp", risk_free_rate=0.065)
    preparer(_spot(timestamp="2026-12-04T04:00:00"))
    newer_job = preparer(_option(timestamp="2026-12-04T04:00:02"))
    older_job = preparer(_option(timestamp="2026-12-04T04:00:01", ltp=310.0))
    assert newer_job is not None and older_job is not None
    newer_result = calculate_analytics_job(newer_job)
    older_result = calculate_analytics_job(older_job)

    store = BoundedAnalyticsResultStore(max_entries=4)
    store.put(newer_result)
    store.put(older_result)
    assert store.get("NIFTY", "2027-01-28", 25000.0, "CE") == newer_result
