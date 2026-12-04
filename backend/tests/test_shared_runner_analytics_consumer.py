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
        spot_timestamp_ns=timestamp_ns, analytics=analytics, price_source="ltp",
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


def _benchmark_analytics_work(record):
    from time import sleep as process_sleep

    process_sleep(0.01)
    return {"symbol": record.symbol, "calculated": True}


def test_shared_runner_event_handler_ingress_stays_bounded_under_analytics_backlog(record_property):
    from threading import Event
    from time import monotonic, monotonic_ns, sleep
    from types import SimpleNamespace

    from app.market_data.analytics_process_pool import BoundedAnalyticsProcessPool
    from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner

    count = 64
    pool = BoundedAnalyticsProcessPool(max_workers=1, max_pending=1)
    runner = SharedIndexMarketDataRunner(instrument_master=object(), manager=object())
    runner.configure_analytics_executor(pool)
    fast_done = Event()
    fast_seen = []
    submitted_at_by_timestamp = {}
    fast_delivery_latencies_ns = []

    class AcceptedState:
        @staticmethod
        def on_record(record):
            return True

        @staticmethod
        def take_admission_sequence(record):
            return None

    runner.state = AcceptedState()
    runner._running = True
    runner._run_generation = 1

    def fast_peer(record):
        fast_seen.append(record.symbol)
        admitted_at_ns = submitted_at_by_timestamp.get(record.timestamp_ns)
        if admitted_at_ns is not None:
            fast_delivery_latencies_ns.append(monotonic_ns() - admitted_at_ns)
        if len(fast_seen) == count:
            fast_done.set()

    try:
        runner.register_consumer(
            "isolated-heavy-analytics",
            _benchmark_analytics_work,
            capacity=count + 4,
            process_isolated=True,
        )
        runner.register_consumer(
            "scanner-fast-peer",
            fast_peer,
            capacity=count + 4,
        )
        runner._consumer_hub.start()
        runner._event_transport.start()

        publish_latencies_ns = []
        expected_symbols = []
        for sequence in range(count):
            record = _option(timestamp_ns=1_800_000_000_000_000_000 + sequence)
            expected_symbols.append(record.symbol)
            started_ns = monotonic_ns()
            submitted_at_by_timestamp[record.timestamp_ns] = started_ns
            runner._on_record(record)
            publish_latencies_ns.append(monotonic_ns() - started_ns)

        ordered = sorted(publish_latencies_ns)
        p50_ns = ordered[int((len(ordered) - 1) * 0.50)]
        p95_ns = ordered[int((len(ordered) - 1) * 0.95)]
        p99_ns = ordered[int((len(ordered) - 1) * 0.99)]
        # Event-handler admission is synchronous but only performs bounded,
        # non-blocking consumer queue writes. Process startup/calculation is
        # intentionally excluded from this producer-side latency measurement.
        assert p99_ns < 100_000_000, {
            "p50_ms": p50_ns / 1e6,
            "p95_ms": p95_ns / 1e6,
            "p99_ms": p99_ns / 1e6,
        }
        record_property("shared_runner_publish_p50_ms", p50_ns / 1e6)
        record_property("shared_runner_publish_p95_ms", p95_ns / 1e6)
        record_property("shared_runner_publish_p99_ms", p99_ns / 1e6)
        assert fast_done.wait(5.0)
        assert fast_seen == expected_symbols
        fast_ordered = sorted(fast_delivery_latencies_ns)
        assert len(fast_ordered) == count
        fast_p50_ns = fast_ordered[int((count - 1) * 0.50)]
        fast_p95_ns = fast_ordered[int((count - 1) * 0.95)]
        fast_p99_ns = fast_ordered[int((count - 1) * 0.99)]
        record_property("scanner_peer_delivery_p50_ms", fast_p50_ns / 1e6)
        record_property("scanner_peer_delivery_p95_ms", fast_p95_ns / 1e6)
        record_property("scanner_peer_delivery_p99_ms", fast_p99_ns / 1e6)

        deadline = monotonic() + 8.0
        while monotonic() < deadline:
            state = runner._consumer_hub.snapshot()["consumers"]["isolated-heavy-analytics"]
            if state["processed"] == count:
                break
            sleep(0.02)
        assert state["processed"] == count
        assert state["errors"] == 0
        transport_metrics = runner._event_transport.snapshot()["lanes"]["options"]
        record_property("shared_runner_option_event_queue_high_watermark", transport_metrics["queue_high_watermark"])
        record_property("shared_runner_option_event_max_queue_lag_ms", transport_metrics["max_queue_lag_ns"] / 1e6)
        record_property("shared_runner_analytics_consumer_max_lag_ms", state["max_queue_lag_ns"] / 1e6)
        drain_deadline = monotonic() + 2.0
        while pool.snapshot()["in_flight"] and monotonic() < drain_deadline:
            sleep(0.01)
        pool_metrics = pool.snapshot()
        record_property("analytics_process_submitted", pool_metrics["submitted"])
        record_property("analytics_process_max_latency_ms", pool_metrics["max_completion_latency_ns"] / 1e6)
        record_property("analytics_process_max_in_flight", pool_metrics["max_in_flight"])
        assert pool_metrics["in_flight"] == 0
        assert pool_metrics["max_in_flight"] <= pool_metrics["max_pending"]
        assert pool_metrics["submitted"] == count
    finally:
        assert runner._event_transport.stop(timeout=3.0, drain=True)
        assert runner._consumer_hub.stop(timeout=3.0, drain=True)
        pool.shutdown()
