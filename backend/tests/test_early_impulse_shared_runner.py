import pytest

from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner


def test_aligned_history_is_cleared_on_disable_and_feed_epoch_change():
    from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()
    quote = TimedQuote("NSE:NSE:26000", 1_000_000_000, 100.0)
    runner._aligned_history.append({"NSE:NSE:26000": quote})
    runner._last_alignment_signature = (("NSE:NSE:26000", 1_000_000_000),)

    runner.disable()
    assert len(runner._aligned_history) == 0
    assert runner._last_alignment_signature is None

    runner.enable()
    runner._aligned_history.append({"NSE:NSE:26000": quote})
    runner.on_session("LIVE", 8, feed_ready=True, connected=True)
    assert len(runner._aligned_history) == 0
    assert runner._last_alignment_signature is None


def test_shared_runner_feed_readiness_is_not_broker_authentication():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()

    assert runner._feed_ready is True
    assert runner.snapshot()["enabled"] is True

    runner.on_session("STOPPED", 8, feed_ready=False, connected=False)
    assert runner._feed_ready is False
    assert runner.snapshot()["history_sizes"] == {}
from app.market_data.contracts import InstrumentKey
from app.market_data.registry import InstrumentDescriptor
from app.scanner.early_impulse_shared_runner_adapter import select_nearest_atm_pair


def _option(token: str, strike: float, side: str) -> InstrumentDescriptor:
    return InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", token),
        symbol=f"NIFTY{strike}{side}",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-03",
        strike=strike,
        option_type=side,
        underlying="NIFTY",
        expiry_type="WEEKLY",
    )


def test_atm_option_pair_selects_nearest_matching_ce_pe():
    descriptors = (
        _option("1", 26000, "CE"),
        _option("2", 26000, "PE"),
        _option("3", 26100, "CE"),
        _option("4", 26100, "PE"),
    )
    pair = select_nearest_atm_pair(descriptors, "NIFTY", 26035)
    assert pair is not None
    assert {item.key.token for item in pair} == {"1", "2"}


def test_nifty_atm_selection_prefers_weekly_when_monthly_chain_is_also_owned():
    from dataclasses import replace

    weekly = tuple(
        replace(_option(f"nifty-weekly-{side}", 26000, side), expiry="2026-12-03")
        for side in ("CE", "PE")
    )
    monthly = tuple(
        replace(
            _option(f"nifty-monthly-{side}", 26000, side),
            expiry="2026-12-31", expiry_type="MONTHLY",
        )
        for side in ("CE", "PE")
    )

    pair = select_nearest_atm_pair(monthly + weekly, "NIFTY", 26000)

    assert pair is not None
    assert {item.expiry_type for item in pair} == {"WEEKLY"}
    assert {item.expiry for item in pair} == {"2026-12-03"}


def test_banknifty_atm_selection_prefers_monthly_when_weekly_chain_is_also_owned():
    from dataclasses import replace

    weekly = tuple(
        replace(
            _option(f"bank-weekly-{side}", 59000, side),
            underlying="BANKNIFTY", expiry="2026-12-03",
        )
        for side in ("CE", "PE")
    )
    monthly = tuple(
        replace(
            _option(f"bank-monthly-{side}", 59000, side),
            underlying="BANKNIFTY", expiry="2026-12-31",
            expiry_type="MONTHLY",
        )
        for side in ("CE", "PE")
    )

    pair = select_nearest_atm_pair(weekly + monthly, "BANKNIFTY", 59000)

    assert pair is not None
    assert {item.underlying for item in pair} == {"BANKNIFTY"}
    assert {item.expiry_type for item in pair} == {"MONTHLY"}
    assert {item.expiry for item in pair} == {"2026-12-31"}


def test_atm_option_pair_orders_supported_expiry_formats_chronologically():
    from dataclasses import replace

    november = tuple(
        replace(_option(f"nov-{side}", 26000, side), expiry="27NOV2026")
        for side in ("CE", "PE")
    )
    december = tuple(
        replace(_option(f"dec-{side}", 26000, side), expiry="03DEC2026")
        for side in ("CE", "PE")
    )

    pair = select_nearest_atm_pair(december + november, "NIFTY", 26000)

    assert pair is not None
    assert {item.expiry for item in pair} == {"27NOV2026"}


def test_atm_option_pair_accepts_supported_hyphenated_expiry_format():
    from dataclasses import replace

    descriptors = tuple(
        replace(_option(f"hyphen-{side}", 26000, side), expiry="27-NOV-2026")
        for side in ("CE", "PE")
    )

    pair = select_nearest_atm_pair(descriptors, "NIFTY", 26000)

    assert pair is not None
    assert {item.expiry for item in pair} == {"27-NOV-2026"}


def test_atm_option_pair_rejects_unsupported_expiry_format():
    from dataclasses import replace

    descriptors = tuple(
        replace(_option(f"bad-{side}", 26000, side), expiry="2026/11/27")
        for side in ("CE", "PE")
    )

    assert select_nearest_atm_pair(descriptors, "NIFTY", 26000) is None



def test_atm_option_pair_rejects_missing_side():
    assert select_nearest_atm_pair((_option("1", 26000, "CE"),), "NIFTY", 26000) is None


def test_atm_option_pair_rejects_equidistant_strikes_independent_of_registry_order():
    descriptors = (
        _option("1", 26000, "CE"),
        _option("2", 26000, "PE"),
        _option("3", 26100, "CE"),
        _option("4", 26100, "PE"),
    )

    assert select_nearest_atm_pair(descriptors, "NIFTY", 26050) is None
    assert select_nearest_atm_pair(tuple(reversed(descriptors)), "NIFTY", 26050) is None



def test_shared_runner_epoch_change_stops_old_consumer_and_clears_option_state():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        state = _State()

        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 9}

    class _Feed:
        stopped = False

        def stop(self):
            self.stopped = True

    class _LocalFeed:
        cleared = []
        def clear_consumer(self, consumer):
            self.cleared.append(consumer)
        def snapshot(self):
            return {}

    local_feed = _LocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=local_feed)
    old_feed = _Feed()
    adapter.feed = old_feed
    adapter._epoch = 8
    adapter._option_keys = ("NFO:NFO:1", "NFO:NFO:2")
    adapter._option_quotes = {"NFO:NFO:1": {"ltp": 100}}
    adapter._option_cumulative = {"NFO:NFO:1": {"volume": 50, "oi": 20}}
    adapter._option_selection = {"NIFTY": {"strike": 26000}}

    adapter._on_record(object())

    assert old_feed.stopped is False
    assert local_feed.cleared == ["early-impulse-pro:shared-runner"]
    assert adapter.feed is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter._option_selection == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False
    assert adapter.snapshot()["last_error"].startswith("SHARED_RUNNER_EPOCH_CHANGED")



def test_shared_runner_not_ready_stops_consumer_and_clears_option_state():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        state = _State()

        def readiness_snapshot(self):
            return {"enabled": False, "run_generation": 10}

    class _LocalFeed:
        cleared = []
        def clear_consumer(self, consumer):
            self.cleared.append(consumer)
        def snapshot(self):
            return {}

    class _Feed:
        stopped = False

        def stop(self):
            self.stopped = True

    local_feed = _LocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=local_feed)
    old_feed = _Feed()
    adapter.feed = old_feed
    adapter._epoch = 9
    adapter._option_keys = ("NFO:NFO:1", "NFO:NFO:2")
    adapter._option_quotes = {"NFO:NFO:1": {"ltp": 100}}
    adapter._option_cumulative = {"NFO:NFO:1": {"volume": 50}}
    adapter._option_selection = {"NIFTY": {"strike": 26000}}

    adapter._on_record(object())

    assert old_feed.stopped is False
    assert local_feed.cleared == ["early-impulse-pro:shared-runner"]
    assert adapter.feed is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter._option_selection == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False
    assert adapter.snapshot()["last_error"].startswith("SHARED_RUNNER_NOT_READY")



def test_atm_option_selection_requires_only_configured_spot_underlying():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Lifecycle:
        def option_descriptors(self):
            return (_option("1", 26000, "CE"), _option("2", 26000, "PE"))

    class _Runner:
        lifecycle = _Lifecycle()

        def snapshot(self):
            return {"latest_spots": {"NIFTY": {"price": 26035, "fresh": True}}}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    pair = adapter._select_atm_option_descriptors("NIFTY")

    assert len(pair) == 2
    assert {item.option_type for item in pair} == {"CE", "PE"}
    assert adapter._option_selection["NIFTY"]["strike"] == 26000


def test_atm_option_selection_fails_closed_when_configured_spot_is_invalid():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Lifecycle:
        def option_descriptors(self):
            return (_option("1", 26000, "CE"), _option("2", 26000, "PE"))

    class _Runner:
        lifecycle = _Lifecycle()

        def snapshot(self):
            return {"latest_spots": {"NIFTY": {"price": float("nan")}}}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    assert adapter._select_atm_option_descriptors("NIFTY") == ()
    assert adapter._option_selection == {}


def test_atm_option_selection_clears_previous_pair_when_new_universe_has_no_pair():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Runner:
        def strategy_universe_snapshot(self):
            return {
                "latest_spots": {"NIFTY": {"price": 26000.0, "fresh": True}},
                "option_descriptors": (),
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    adapter.signal_runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "old-ce", "pe_key": "old-pe",
    })

    assert adapter._select_atm_option_descriptors("NIFTY") == ()
    assert adapter._option_selection == {}
    assert adapter.signal_runner._option_pair_selection is None
    assert adapter.signal_runner.snapshot()["option_quote_count"] == 0


def test_atm_option_pair_selects_nearest_complete_expiry_without_mixing_legs():
    weekly_ce = _option("1", 26000, "CE")
    weekly_pe = _option("2", 26000, "PE")
    monthly_ce = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "3"),
        symbol="NIFTY26000CE_MONTHLY",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-31",
        strike=26000,
        option_type="CE",
        underlying="NIFTY",
        expiry_type="MONTHLY",
    )
    monthly_pe = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "4"),
        symbol="NIFTY26000PE_MONTHLY",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-31",
        strike=26000,
        option_type="PE",
        underlying="NIFTY",
        expiry_type="MONTHLY",
    )
    pair = select_nearest_atm_pair(
        (monthly_pe, weekly_ce, monthly_ce, weekly_pe), "NIFTY", 26000
    )
    assert pair is not None
    assert {item.key.token for item in pair} == {"1", "2"}
    assert {item.expiry_type for item in pair} == {"WEEKLY"}


def test_atm_option_pair_falls_back_to_next_expiry_when_nearest_is_incomplete():
    weekly_ce = _option("1", 26000, "CE")
    monthly_ce = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "3"),
        symbol="NIFTY26000CE_NEXT_WEEKLY",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-10",
        strike=26000,
        option_type="CE",
        underlying="NIFTY",
        expiry_type="WEEKLY",
    )
    monthly_pe = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "4"),
        symbol="NIFTY26000PE_NEXT_WEEKLY",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-10",
        strike=26000,
        option_type="PE",
        underlying="NIFTY",
        expiry_type="WEEKLY",
    )
    pair = select_nearest_atm_pair(
        (weekly_ce, monthly_pe, monthly_ce), "NIFTY", 26000
    )
    assert pair is not None
    assert {item.key.token for item in pair} == {"3", "4"}
    assert {item.expiry_type for item in pair} == {"WEEKLY"}


def test_atm_option_pair_fails_closed_when_no_expiry_has_complete_pair():
    weekly_ce = _option("1", 26000, "CE")
    monthly_pe = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "4"),
        symbol="NIFTY26000PE_MONTHLY",
        instrument_type="option",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-31",
        strike=26000,
        option_type="PE",
        underlying="NIFTY",
        expiry_type="MONTHLY",
    )
    assert select_nearest_atm_pair(
        (weekly_ce, monthly_pe), "NIFTY", 26000
    ) is None



def test_cumulative_volume_counter_reset_is_unavailable_not_zero():
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    runner = EarlyImpulseLiveRunner()
    identity = "NSE:NSE:26000"
    runner.configure_roles({
        identity: "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()

    def record(volume, timestamp):
        return MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "26000"),
            symbol="NIFTY", instrument_type=InstrumentType.INDEX,
            timestamp_ns=timestamp, ltp=100.0, close=100.0,
            bid=99.9, ask=100.0, bid_qty=10, ask_qty=10, volume=volume,
        )

    for volume, received in ((100, 1_000_000_000), (120, 1_100_000_000), (5, 1_200_000_000)):
        runner.on_tick(record(volume, received), 7, True, received)
    history = runner._history[identity]
    assert history[-2].volume_delta == 20
    assert history[-1].volume_delta is None
    assert runner._last_volume[identity] == 5


def test_runner_waits_until_every_role_advances_before_appending_frame(monkeypatch):
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner import early_impulse_signal_runner as runner_module
    from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

    runner = EarlyImpulseLiveRunner()
    roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }
    runner.configure_roles(roles)
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()
    previous = {
        key: TimedQuote(key, 1_000_000_000, 100.0)
        for key in roles
    }
    runner._aligned_history.append(previous)
    runner._last_alignment_signature = tuple(
        (key, 1_000_000_000) for key in roles
    )

    monkeypatch.setattr(runner_module, "build_synchronized_snapshot", lambda *args, **kwargs: {
        "aligned": True,
        "quotes": {
            "NSE:NSE:26000": {"timestamp_ns": 1_100_000_000, "price": 100.1},
            "NFO:NFO:12345": {"timestamp_ns": 1_000_000_000, "price": 100.0},
            "NSE:NSE:26009": {"timestamp_ns": 1_100_000_000, "price": 100.1},
        },
        "observed_skew_ns": 100_000_000,
    })
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_100_000_000, ltp=100.1, close=100.1,
        bid=100.0, ask=100.1, bid_qty=10, ask_qty=10, volume=100,
    )
    result = runner.on_tick(record, 7, True, 1_100_000_000)

    assert result is None
    assert len(runner._aligned_history) == 1
    assert runner.snapshot()["last_result"]["status"] == "WAITING_FOR_ALL_ROLE_ADVANCE"
    assert runner.snapshot()["last_result"]["role_timestamp_deltas_ns"]["NFO:NFO:12345"] == 0


def test_adapter_reports_queue_delay_callback_duration_and_source_age():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    callback_started = monotonic_ns()
    received = callback_started - 5_000_000
    exchange = time_ns() - 12_000_000
    adapter._record_latency(callback_started, received, exchange)

    latency = adapter.snapshot()["latency"]
    assert latency["samples"] == 1
    assert latency["last_queue_delay_ms"] >= 5
    assert latency["last_source_age_ms"] >= 12
    assert latency["clock_domains"] == {
        "queue_delay": "monotonic", "source_age": "wall_clock"
    }


def test_adapter_marks_mismatched_monotonic_clock_sample_invalid():
    from time import monotonic_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    adapter._record_latency(monotonic_ns(), monotonic_ns() + 1_000_000, None)
    latency = adapter.snapshot()["latency"]
    assert latency["samples"] == 0
    assert latency["invalid_clock_samples"] == 1


def test_adapter_rejects_tick_that_waited_beyond_local_queue_freshness_budget():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    callback_started = monotonic_ns()
    received = callback_started - adapter._max_queue_delay_limit_ns - 1
    assert adapter._record_latency(callback_started, received, time_ns()) is False
    latency = adapter.snapshot()["latency"]
    assert latency["queue_delay_rejections"] == 1
    assert latency["last_queue_delay_ms"] > latency["max_queue_delay_limit_ms"]


def test_adapter_rejects_stale_exchange_source_timestamp():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    assert adapter._record_latency(
        monotonic_ns(), monotonic_ns() - 1_000_000, time_ns() - adapter.signal_runner.max_age_ns - 1
    ) is False
    assert adapter.snapshot()["latency"]["source_age_rejections"] == 1


def test_adapter_rejects_invalid_monotonic_receive_clock_for_freshness():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    assert adapter._record_latency(
        monotonic_ns(), monotonic_ns() + 1_000_000, time_ns()
    ) is False
    latency = adapter.snapshot()["latency"]
    assert latency["invalid_clock_samples"] == 1
    assert latency["queue_delay_rejections"] == 0


def test_adapter_separates_invalid_and_future_exchange_timestamps(monkeypatch):
    from time import monotonic_ns, time_ns
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    now_mono = monotonic_ns()
    now_wall = time_ns()
    monkeypatch.setattr(adapter_module, "time_ns", lambda: now_wall)

    assert adapter._record_latency(now_mono, now_mono, None) is False
    assert adapter._record_latency(now_mono, now_mono, now_wall + 1) is False

    latency = adapter.snapshot()["latency"]
    assert latency["invalid_source_timestamp_samples"] == 1
    assert latency["future_source_timestamp_rejections"] == 1
    assert latency["source_age_rejections"] == 0



def test_adapter_measures_complete_callback_duration_including_processing():
    from time import sleep
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())

    def slow_process(_record, _started_ns, _generation=None):
        sleep(0.01)

    adapter._process_record = slow_process
    adapter._on_record(object())

    latency = adapter.snapshot()["latency"]
    assert latency["last_callback_duration_ms"] >= 8
    assert latency["max_callback_duration_ms"] >= latency["last_callback_duration_ms"]



def test_stale_queue_tick_never_reaches_signal_runner_history():
    from time import monotonic_ns, time_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        state = _State()

        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 3}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    identity = "NSE:NSE:26000"
    adapter._roles = {identity: "spot", "NFO:NFO:12345": "future", "NSE:NSE:26009": "cross"}
    adapter._epoch = 3
    seen = []
    adapter.signal_runner.on_tick = lambda *args, **kwargs: seen.append(args)
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=1, ltp=26000.0,
        exchange_timestamp_ns=time_ns(),
        received_at_monotonic_ns=monotonic_ns() - adapter._max_queue_delay_limit_ns - 10,
    )

    adapter._on_record(record)

    assert seen == []
    assert adapter.signal_runner._history == {}
    assert adapter.snapshot()["latency"]["queue_delay_rejections"] == 1
    assert adapter.snapshot()["latency"]["last_callback_duration_ms"] is not None


def test_stale_queue_option_tick_never_mutates_option_context():
    from time import monotonic_ns, time_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        state = _State()

        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 4}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    adapter._roles = {"NSE:NSE:26000": "spot", "NFO:NFO:12345": "future", "NSE:NSE:26009": "cross"}
    adapter._epoch = 4
    option_key = "NFO:NFO:777"
    adapter._option_keys = (option_key,)
    option = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "777"), symbol="NIFTY26000CE",
        instrument_type=InstrumentType.OPTION, timestamp_ns=1, ltp=100.0,
        exchange_timestamp_ns=time_ns(),
        received_at_monotonic_ns=monotonic_ns() - adapter._max_queue_delay_limit_ns - 10,
        underlying="NIFTY", expiry="2026-12-03", strike=26000, option_type=OptionType.CALL,
        volume=100, oi=200,
    )

    adapter._on_record(option)

    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner._option_quotes == {}
    assert adapter.snapshot()["latency"]["queue_delay_rejections"] == 1



def test_failed_feed_start_clears_partially_registered_local_consumer(monkeypatch):
    import threading
    import pytest
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentRegistry
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    ce, pe = _option("901", 26000, "CE"), _option("902", 26000, "PE")
    spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type="index", exchange="NSE", segment="NSE",
        underlying="NIFTY",
    )
    future = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "12345"), symbol="NIFTY-FUT",
        instrument_type="future", exchange="NFO", segment="NFO",
        underlying="NIFTY",
    )
    cross = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"), symbol="BANKNIFTY",
        instrument_type="index", exchange="NSE", segment="NSE",
        underlying="BANKNIFTY",
    )
    registry = InstrumentRegistry()
    registry.register_many((spot, future, cross))
    class _SpotFeed:
        manager = type("Manager", (), {"registry": registry})()
    class _Lifecycle:
        _lock = threading.RLock()
        _spot_feed = _SpotFeed()
        def active_keys(self):
            return (spot.key, future.key, cross.key)
        def option_descriptors(self):
            return (ce, pe)
    class _State:
        def is_instrument_allowed(self, key):
            return key in {spot.key, future.key, cross.key, ce.key, pe.key}
    class _Runner:
        lifecycle = _Lifecycle()
        state = _State()
        readiness_calls = 0
        def readiness_snapshot(self):
            self.readiness_calls += 1
            return {"enabled": True, "run_generation": 11}
        def snapshot(self):
            return {"latest_spots": {"NIFTY": {"price": 26010, "fresh": True}}}

    class _LocalFeed:
        cleared = []
        callbacks = {}
        captured_callbacks = []
        def register_normalized_callback(self, consumer, callback):
            self.callbacks[consumer] = callback
            self.captured_callbacks.append(callback)
        def clear_consumer(self, consumer):
            self.cleared.append(consumer)
            self.callbacks.pop(consumer, None)
        def snapshot(self):
            return {}
    local_feed = _LocalFeed()

    class _PartiallyStartedFeed:
        start_count = 0
        def __init__(self, consumer, *, manager, warm_start):
            self.consumer = consumer
            self.manager = manager
            self.started = False
        def start(self, descriptors, callback):
            type(self).start_count += 1
            self.manager.register_normalized_callback(self.consumer, callback)
            if type(self).start_count <= 3:
                raise RuntimeError(f"simulated subscribe failure {type(self).start_count}")
            self.started = True
        def stop(self):
            self.started = False

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _PartiallyStartedFeed)
    monkeypatch.setattr(adapter_module, "sleep", lambda _seconds: None)
    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=local_feed)
    adapter.configure_roles({
        spot.key.value: "spot",
        future.key.value: "future",
        cross.key.value: "cross",
    })
    generation_before_start = adapter._callback_generation

    with pytest.raises(RuntimeError, match="simulated subscribe failure"):
        adapter.start()

    assert local_feed.cleared == [adapter_module.CONSUMER]
    assert adapter.feed is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter._option_selection == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False

    # Two recovery retries fail after the initial failed start; the third
    # recovery attempt succeeds with a fresh callback generation.
    result = adapter.recover(max_attempts=3)

    assert result["status"] == "RUNNING"
    assert _PartiallyStartedFeed.start_count == 4
    assert local_feed.cleared == [adapter_module.CONSUMER] * 3
    assert adapter.feed is not None
    assert adapter._callback_generation == generation_before_start + 7
    assert adapter.snapshot()["recovery"]["attempts_total"] == 3
    assert adapter.snapshot()["recovery"]["failures_total"] == 2
    assert len(adapter._option_keys) == 2
    assert adapter._option_selection["NIFTY"]["ce_key"] in adapter._option_keys
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner.snapshot()["enabled"] is True
    assert adapter.signal_runner._consumer_generation == adapter._callback_generation

    # Replaying callbacks from all failed attempts cannot reach processing;
    # the callback from the successful attempt is accepted by the new fence.
    accepted = []
    adapter._process_record = lambda record, started_ns, generation: accepted.append(
        (record, generation)
    )
    readiness_calls_after_recovery = adapter.runner.readiness_calls
    for stale_callback in local_feed.captured_callbacks[:3]:
        stale_callback("retired")
    assert accepted == []
    assert adapter.runner.readiness_calls == readiness_calls_after_recovery

    active_callback = local_feed.captured_callbacks[3]
    active_callback("current")
    assert accepted == [("current", adapter._callback_generation)]
    assert adapter.signal_runner.store.snapshot()["signal_count"] == 0



def test_adapter_publishes_feed_epoch_before_synchronous_start_callback(monkeypatch):
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="NIFTY",
    )
    future = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "12345"), symbol="NIFTY-FUT",
        instrument_type="future", exchange="NFO", segment="NFO", underlying="NIFTY",
    )
    cross = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"), symbol="BANKNIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="BANKNIFTY",
    )
    ce, pe = _option("901", 26000, "CE"), _option("902", 26000, "PE")

    class _Runner:
        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 23}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    monkeypatch.setattr(adapter, "_active_descriptors", lambda: {
        spot.key.value: spot, future.key.value: future, cross.key.value: cross,
    })
    monkeypatch.setattr(adapter, "_select_atm_option_descriptors", lambda _underlying: (ce, pe))
    callback_observations = []
    adapter._on_record_for_generation = lambda _record, _generation: callback_observations.append((adapter.feed, adapter._epoch))

    class _SynchronousFeed:
        def __init__(self, consumer, *, manager, warm_start):
            self.started = False
        def start(self, descriptors, callback):
            self.started = True
            callback(object())
        def stop(self):
            pass

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _SynchronousFeed)
    result = adapter.start()

    assert len(callback_observations) == 1
    assert callback_observations[0][0] is adapter.feed
    assert callback_observations[0][1] == 23
    assert result["status"] == "RUNNING"
    assert adapter.signal_runner.snapshot()["enabled"] is True
    # The consumer generation is installed before feed.start() can synchronously
    # deliver its first callback, and diagnostics expose the exact fence.
    assert adapter.signal_runner.snapshot()["consumer_generation"] == adapter._callback_generation



def test_adapter_stop_does_not_hold_state_lock_while_waiting_for_callback():
    import threading
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    callback_finished = threading.Event()
    stop_entered = threading.Event()

    class _Feed:
        def stop(self):
            stop_entered.set()
            assert callback_finished.wait(timeout=1.0), "callback blocked behind adapter state lock"

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    adapter.feed = _Feed()
    adapter._epoch = 5
    adapter._option_keys = ("NFO:NFO:1", "NFO:NFO:2")
    adapter._option_quotes = {"NFO:NFO:1": {"ltp": 100}}
    adapter._option_cumulative = {"NFO:NFO:1": {"volume": 10}}
    adapter._option_selection = {"NIFTY": {"strike": 26000}}

    def callback_finisher():
        assert stop_entered.wait(timeout=1.0)
        with adapter._lock:
            callback_finished.set()

    callback_thread = threading.Thread(target=callback_finisher)
    callback_thread.start()
    result = adapter.stop()
    callback_thread.join(timeout=1.0)

    assert not callback_thread.is_alive()
    assert result["status"] == "STOPPED"
    assert adapter._epoch is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter._option_selection == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False



def test_real_local_feed_stop_is_callback_barrier_without_adapter_lock_deadlock():
    import threading
    from time import monotonic_ns, time_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.market_data.registry import InstrumentDescriptor
    from app.market_data.shared_index_local_feed import SharedIndexRunnerLocalFeedManager
    from app.market_data.common_strategy_feed import CommonStrategyMarketFeed
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter, CONSUMER

    key = InstrumentKey("NSE", "NSE", "26000")
    descriptor = InstrumentDescriptor(
        key=key, symbol="NIFTY", instrument_type="index",
        exchange="NSE", segment="NSE", underlying="NIFTY",
    )

    class _State:
        def __init__(self):
            self._publish = lambda _record: None
        def is_instrument_allowed(self, candidate):
            return candidate == key

    class _Runner:
        def __init__(self):
            self.state = _State()

    runner = _Runner()
    local_feed = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=8)
    local_feed.registry.register_many((descriptor,))
    local_feed.attach()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    feed = CommonStrategyMarketFeed(CONSUMER, manager=local_feed, warm_start=False)
    callback_entered = threading.Event()
    allow_callback_to_finish = threading.Event()

    def callback(_record):
        callback_entered.set()
        assert allow_callback_to_finish.wait(timeout=2.0)
        # This lock acquisition must remain possible while adapter.stop()
        # waits at CommonStrategyMarketFeed's callback epoch barrier.
        with adapter._lock:
            pass

    adapter.feed = feed
    feed.start((descriptor,), callback)
    stop_entered = threading.Event()
    original_stop = feed.stop
    def observed_stop():
        stop_entered.set()
        original_stop()
    feed.stop = observed_stop
    record = MarketDataRecord(
        instrument=key, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=time_ns(), exchange_timestamp_ns=time_ns(),
        received_at_monotonic_ns=monotonic_ns(), ltp=26000.0,
    )
    runner.state._publish(record)
    assert callback_entered.wait(timeout=1.0)

    stopped = threading.Event()
    stop_thread = threading.Thread(target=lambda: (adapter.stop(), stopped.set()))
    stop_thread.start()
    assert stop_entered.wait(timeout=1.0)
    # stop() is now blocked on the real feed callback barrier. The callback
    # must still be able to acquire the adapter state lock and complete.
    allow_callback_to_finish.set()
    assert stopped.wait(timeout=2.0), "adapter stop deadlocked against in-flight feed callback"
    stop_thread.join(timeout=1.0)
    assert not stop_thread.is_alive()
    assert adapter.feed is None
    assert local_feed.snapshot()["consumer_count"] == 0
    local_feed.close()



def test_real_local_feed_callback_can_retire_itself_when_runner_not_ready():
    import threading
    from time import monotonic_ns, time_ns, sleep
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.market_data.registry import InstrumentDescriptor
    from app.market_data.shared_index_local_feed import SharedIndexRunnerLocalFeedManager
    from app.market_data.common_strategy_feed import CommonStrategyMarketFeed
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter, CONSUMER

    key = InstrumentKey("NSE", "NSE", "26000")
    descriptor = InstrumentDescriptor(
        key=key, symbol="NIFTY", instrument_type="index",
        exchange="NSE", segment="NSE", underlying="NIFTY",
    )

    class _State:
        def __init__(self):
            self._publish = lambda _record: None
        def is_instrument_allowed(self, candidate):
            return candidate == key

    class _Runner:
        def __init__(self):
            self.state = _State()
        def readiness_snapshot(self):
            return {"enabled": False, "run_generation": 2}

    runner = _Runner()
    local_feed = SharedIndexRunnerLocalFeedManager(runner, queue_capacity=8)
    local_feed.registry.register_many((descriptor,))
    local_feed.attach()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._epoch = 1
    feed = CommonStrategyMarketFeed(CONSUMER, manager=local_feed, warm_start=False)
    adapter.feed = feed
    retired = threading.Event()
    original_disable = adapter.signal_runner.disable
    def observed_disable():
        original_disable()
        retired.set()
    adapter.signal_runner.disable = observed_disable
    feed.start((descriptor,), adapter._on_record)

    record = MarketDataRecord(
        instrument=key, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=time_ns(), exchange_timestamp_ns=time_ns(),
        received_at_monotonic_ns=monotonic_ns(), ltp=26000.0,
    )
    runner.state._publish(record)
    assert retired.wait(timeout=1.0)
    assert adapter.feed is None
    assert adapter.signal_runner.snapshot()["enabled"] is False
    deadline = monotonic_ns() + 1_000_000_000
    while local_feed.snapshot()["consumer_count"] and monotonic_ns() < deadline:
        sleep(0.01)
    assert local_feed.snapshot()["consumer_count"] == 0
    local_feed.close()



def test_callback_from_previous_feed_generation_cannot_mutate_restarted_adapter():
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        state = _State()

        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 9}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    adapter._roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }
    adapter._epoch = 9
    old_generation = adapter._callback_generation
    adapter._callback_generation += 1
    adapter._epoch = 10
    adapter._last_error = "new feed generation remains untouched"
    adapter._option_quotes = {"new-generation": {"ltp": 123.0}}
    adapter._option_cumulative = {"new-generation": {"volume": 50}}

    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=1, ltp=26000.0,
    )

    adapter._on_record_for_generation(record, old_generation)

    assert adapter._epoch == 10
    assert adapter._last_error == "new feed generation remains untouched"
    assert adapter._option_quotes == {"new-generation": {"ltp": 123.0}}
    assert adapter._option_cumulative == {"new-generation": {"volume": 50}}
    assert adapter.signal_runner._history == {}
    assert adapter.snapshot()["latency"]["last_callback_duration_ms"] is None



def test_real_feed_callback_closure_is_fenced_after_stop_and_restart(monkeypatch):
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="NIFTY",
    )
    future = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "12345"), symbol="NIFTY-FUT",
        instrument_type="future", exchange="NFO", segment="NFO", underlying="NIFTY",
    )
    cross = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"), symbol="BANKNIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="BANKNIFTY",
    )
    ce, pe = _option("901", 26000, "CE"), _option("902", 26000, "PE")

    class _Runner:
        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 31}

    class _LocalFeed:
        def snapshot(self):
            return {}

    callbacks = []

    class _CapturingFeed:
        def __init__(self, consumer, *, manager, warm_start):
            self.started = False
        def start(self, descriptors, callback):
            self.started = True
            callbacks.append(callback)
        def stop(self):
            self.started = False

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _CapturingFeed)
    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    monkeypatch.setattr(adapter, "_active_descriptors", lambda: {
        spot.key.value: spot, future.key.value: future, cross.key.value: cross,
    })
    monkeypatch.setattr(adapter, "_select_atm_option_descriptors", lambda _underlying: (ce, pe))
    processed = []
    adapter._process_record = lambda _record, _started, generation=None: processed.append(generation)

    adapter.start()
    old_callback = callbacks[-1]
    adapter.stop()
    adapter.start()
    current_callback = callbacks[-1]

    old_callback(object())
    assert processed == []

    current_callback(object())
    assert len(processed) == 1
    assert processed[0] == adapter._callback_generation
    assert adapter.snapshot()["status"] == "RUNNING"
    adapter.stop()


@pytest.mark.parametrize("retired_role", ["future", "option"])
def test_any_selected_contract_rotation_retires_consumer_on_next_core_tick(retired_role):
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    spot_key = InstrumentKey("NSE", "NSE", "26000")
    future_key = InstrumentKey("NFO", "NFO", "12345")
    cross_key = InstrumentKey("NSE", "NSE", "26009")
    option_key = InstrumentKey("NFO", "NFO", "777")

    class _State:
        def __init__(self):
            self.allowed = {spot_key.value, future_key.value, cross_key.value, option_key.value}
        def is_instrument_allowed(self, key):
            return key.value in self.allowed

    class _Runner:
        def __init__(self):
            self.state = _State()
        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 7}

    class _LocalFeed:
        def __init__(self):
            self.cleared = []
        def clear_consumer(self, consumer):
            self.cleared.append(consumer)
        def snapshot(self):
            return {}

    runner = _Runner()
    local_feed = _LocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._roles = {
        spot_key.value: "spot",
        future_key.value: "future",
        cross_key.value: "cross",
    }
    adapter._option_keys = (option_key.value,)
    adapter._epoch = 7
    adapter.feed = object()
    adapter._option_quotes = {option_key.value: {"ltp": 100.0}}
    adapter._option_cumulative = {option_key.value: {"volume": 10}}

    runner.state.allowed.remove(
        future_key.value if retired_role == "future" else option_key.value
    )
    # The next still-valid spot tick must detect a different selected contract
    # disappearing; waiting for that retired contract to tick again is unsafe.
    record = MarketDataRecord(
        instrument=spot_key, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=1, ltp=26000.0,
    )

    adapter._process_record(record, 1, adapter._callback_generation)

    assert local_feed.cleared == ["early-impulse-pro:shared-runner"]
    assert adapter.feed is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False
    assert "ROTATED_OUT" in adapter.snapshot()["last_error"]

def test_role_rebinding_uses_stable_underlying_and_instrument_identity():
    import pytest
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, segment, token, symbol, kind, underlying):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, segment, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=segment,
            underlying=underlying,
        )

    old_spot = descriptor("NSE", "NSE", "26000", "NIFTY", "index", "NIFTY")
    new_future = descriptor("NFO", "NFO", "98765", "NIFTY-DEC-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    adapter._roles = {
        old_spot.key.value: "spot",
        "NFO:NFO:12345": "future",
        cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }

    resolved = adapter._resolve_active_roles({
        old_spot.key.value: old_spot,
        new_future.key.value: new_future,
        cross.key.value: cross,
    })

    assert resolved == {
        old_spot.key.value: "spot",
        new_future.key.value: "future",
        cross.key.value: "cross",
    }


def test_role_rebinding_fails_closed_for_missing_or_ambiguous_active_contracts():
    import pytest
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def future(token):
        return InstrumentDescriptor(
            key=InstrumentKey("NFO", "NFO", token), symbol=f"NIFTY-FUT-{token}",
            instrument_type="future", exchange="NFO", segment="NFO", underlying="NIFTY",
        )

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    with pytest.raises(RuntimeError, match="expected one active index, found 0"):
        adapter._resolve_active_roles({})
    spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="NIFTY",
    )
    cross = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"), symbol="BANKNIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="BANKNIFTY",
    )
    with pytest.raises(RuntimeError, match="expected one active future, found 2"):
        adapter._resolve_active_roles({
            spot.key.value: spot, cross.key.value: cross,
            "NFO:NFO:1": future("1"), "NFO:NFO:2": future("2"),
        })




def test_bounded_recovery_retries_only_while_operator_intent_is_enabled(monkeypatch):
    import pytest
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    adapter._desired_enabled = True
    attempts = []

    def fail_twice_then_start():
        attempts.append(True)
        if len(attempts) < 3:
            raise RuntimeError("runner not ready")
        adapter.feed = object()
        return {"status": "RUNNING"}

    monkeypatch.setattr(adapter, "_start", fail_twice_then_start)
    monkeypatch.setattr("app.scanner.early_impulse_shared_runner_adapter.sleep", lambda _seconds: None)

    assert adapter.recover(max_attempts=3) == {"status": "RUNNING"}
    assert len(attempts) == 3
    snapshot = adapter.snapshot()
    assert snapshot["desired_enabled"] is True
    assert snapshot["recovery"]["attempts_total"] == 3
    assert snapshot["recovery"]["failures_total"] == 2


def test_bounded_recovery_refuses_operator_off_and_invalid_retry_budget():
    import pytest
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    with pytest.raises(RuntimeError, match="operator-disabled"):
        adapter.recover()
    with pytest.raises(ValueError, match="between 1 and 3"):
        adapter.recover(max_attempts=4)
    assert adapter.snapshot()["recovery"]["attempts_total"] == 0


def test_start_is_idempotent_when_local_consumer_is_already_running():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    existing_feed = object()
    adapter.feed = existing_feed

    result = adapter.start()

    assert result["status"] == "RUNNING"
    assert adapter.feed is existing_feed
    assert adapter.snapshot()["desired_enabled"] is True



def test_recovery_supervisor_intent_is_lock_only_and_respects_stop():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    adapter._roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }

    assert adapter.recovery_requested() is False
    adapter._desired_enabled = True
    assert adapter.recovery_requested() is True
    adapter.feed = object()
    assert adapter.recovery_requested() is False
    adapter.feed = None
    adapter._desired_enabled = False
    assert adapter.recovery_requested() is False


def test_start_uses_one_atomic_runner_universe_snapshot(monkeypatch):
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, token, symbol, kind, underlying, *, strike=None, side=None):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, exchange, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=exchange,
            underlying=underlying, strike=strike, option_type=side,
            expiry="2026-12-03" if kind == "option" else None,
            expiry_type="WEEKLY" if kind == "option" else None,
        )

    spot = descriptor("NSE", "26000", "NIFTY", "index", "NIFTY")
    future = descriptor("NFO", "12345", "NIFTY-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    ce = descriptor("NFO", "901", "NIFTY-CE", "option", "NIFTY", strike=26000, side="CE")
    pe = descriptor("NFO", "902", "NIFTY-PE", "option", "NIFTY", strike=26000, side="PE")

    class _Runner:
        def __init__(self):
            self.calls = 0
        def strategy_universe_snapshot(self):
            self.calls += 1
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": 44,
                "active_descriptors": {
                    spot.key.value: spot, future.key.value: future, cross.key.value: cross,
                    ce.key.value: ce, pe.key.value: pe,
                },
                "option_descriptors": (ce, pe),
                "latest_spots": {"NIFTY": {"price": 26001.0, "timestamp_ns": 1, "fresh": True}},
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    class _Feed:
        def __init__(self, consumer, *, manager, warm_start):
            self.started = False
        def start(self, descriptors, callback):
            self.started = True
            self.descriptors = tuple(descriptors)
        def stop(self):
            self.started = False

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _Feed)
    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, _LocalFeed())
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }

    result = adapter.start()

    assert result["status"] == "RUNNING"
    assert runner.calls == 1
    assert adapter._epoch == 44
    assert adapter._option_keys == (ce.key.value, pe.key.value)
    assert set(adapter.feed.descriptors) == {spot, future, cross, ce, pe}
    adapter.stop()


def test_atm_option_selection_fails_closed_when_spot_is_stale_or_unverified():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    ce, pe = _option("stale-ce", 26000, "CE"), _option("stale-pe", 26000, "PE")

    class _Runner:
        def __init__(self, fresh):
            self.fresh = fresh
        def strategy_universe_snapshot(self):
            return {
                "latest_spots": {"NIFTY": {"price": 26000.0, "timestamp_ns": 1, "fresh": self.fresh}},
                "option_descriptors": (ce, pe),
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    for freshness in (False, None):
        adapter = EarlyImpulseSharedRunnerAdapter(_Runner(freshness), _LocalFeed())
        assert adapter._select_atm_option_descriptors("NIFTY") == ()
        assert adapter._option_selection == {}


def test_option_quote_cache_rejects_stale_and_invalid_market_data():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "fresh", "pe_key": "missing",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()

    def quote(key, *, received=None, exchange=None, ltp=100.0, bid=99.0, ask=101.0,
              bid_qty=10, ask_qty=12):
        return {
            "key": key, "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY", "option_type": "CE",
            "received_at_monotonic_ns": monotonic_ns() if received is None else received,
            "exchange_timestamp_ns": time_ns() if exchange is None else exchange,
            "ltp": ltp, "bid": bid, "ask": ask,
            "bid_qty": bid_qty, "ask_qty": ask_qty,
        }

    runner.on_option_quote(quote("fresh"), 7)
    assert runner.snapshot()["option_quote_count"] == 1

    runner.on_option_quote(quote("stale", received=monotonic_ns() - 3_000_000_000), 7)
    runner.on_option_quote(quote("crossed", bid=102.0, ask=101.0), 7)
    runner.on_option_quote(quote("bad-depth", bid_qty=-1), 7)
    runner.on_option_quote(quote("bad-ltp", ltp=float("nan")), 7)
    runner.on_option_quote(quote("future-source", exchange=time_ns() + 5_000_000_000), 7)

    assert runner.snapshot()["option_quote_count"] == 1
    assert set(runner._option_quotes) == {"fresh"}


def test_option_quote_cache_rejects_quote_from_old_feed_epoch():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 8, feed_ready=True, connected=True)
    runner.enable()
    runner.on_option_quote({
        "key": "old-epoch", "received_at_monotonic_ns": monotonic_ns(),
        "exchange_timestamp_ns": time_ns(), "ltp": 100.0,
        "bid": 99.0, "ask": 101.0,
    }, 7)
    assert runner.snapshot()["option_quote_count"] == 0



def test_option_pair_context_requires_both_matching_synchronized_legs():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "NFO:NFO:901", "pe_key": "NFO:NFO:902",
    })
    runner.on_session("LIVE", 11, feed_ready=True, connected=True)
    runner.enable()
    received = monotonic_ns()
    exchange = time_ns()

    def quote(key, side, *, recv=received, exch=exchange, strike=26000.0, expiry="2026-12-03"):
        return {
            "key": key, "underlying": "NIFTY", "strike": strike, "expiry": expiry,
            "expiry_type": "WEEKLY", "option_type": side, "ltp": 100.0, "bid": 99.0, "ask": 101.0,
            "bid_qty": 10, "ask_qty": 12,
            "received_at_monotonic_ns": recv, "exchange_timestamp_ns": exch,
        }

    runner.on_option_quote(quote("NFO:NFO:901", "CE"), 11)
    assert runner.snapshot()["option_pair_ready"] is False
    runner.on_option_quote(quote("NFO:NFO:902", "PE", recv=monotonic_ns(),
                                 exch=time_ns()), 11)
    assert runner.snapshot()["option_pair_ready"] is True
    assert runner.snapshot()["option_quote_count"] == 2


def test_option_pair_cache_must_align_with_current_synchronized_frame():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 121, feed_ready=True, connected=True)
    runner.enable()

    received, exchange = monotonic_ns(), time_ns()
    for key, side in (("CE", "CE"), ("PE", "PE")):
        runner.on_option_quote({
            "key": key, "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "option_type": side, "ltp": 100.0, "bid": 99.0, "ask": 101.0,
            "bid_qty": 10, "ask_qty": 12,
            "received_at_monotonic_ns": received,
            "exchange_timestamp_ns": exchange,
        }, 121)

    assert runner._option_pair_ready_locked(received, exchange) is True
    assert runner._option_pair_frame_aligned_locked(received, received, exchange) is True
    # The cached pair remains individually fresh, but no longer belongs to the
    # next synchronized underlying frame and therefore cannot corroborate it.
    next_frame = received + 600_000_000
    assert runner._option_pair_ready_locked(next_frame, exchange + 600_000_000) is True
    assert runner._option_pair_frame_aligned_locked(
        next_frame, next_frame, exchange + 600_000_000
    ) is False
    assert runner._option_pair_frame_aligned_locked(True, next_frame, exchange) is False

    from app.scanner.early_impulse_synchronized_snapshot import TimedQuote
    runner._aligned_history.append({
        "NSE:NSE:26000": TimedQuote("NSE:NSE:26000", received, 26000.0),
    })
    health = runner.snapshot()
    assert health["option_pair_ready"] is True
    assert health["option_pair_frame_aligned"] is True
    assert health["option_pair_frame_received_ns"] == received

    runner._aligned_history[-1]["NSE:NSE:26000"] = TimedQuote(
        "NSE:NSE:26000", next_frame, 26000.0
    )
    health = runner.snapshot()
    assert health["option_pair_ready"] is True
    assert health["option_pair_frame_aligned"] is False


def test_adapter_health_exposes_frame_alignment_from_single_runner_snapshot(monkeypatch):
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class LocalFeed:
        def snapshot(self):
            return {"consumer_count": 1, "subscription_count": 3}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), LocalFeed())
    calls = []
    monkeypatch.setattr(adapter.signal_runner, "snapshot", lambda: (
        calls.append(True) or {
            "option_pair_ready": True,
            "option_pair_frame_aligned": False,
            "option_pair_frame_received_ns": 123456789,
            "option_pair_state": "WAITING_FOR_PE",
            "option_pair_rejection_reason": "OPTION_PAIR_LEG_MISSING",
            "option_pair_evaluation_usable": False,
            "option_pair_refresh": {
                "invalidation_reasons": {"PE": "CROSSED_BOOK"},
            },
        }
    ))
    adapter._option_quotes = {
        "CE": {"key": "CE", "ltp": 100.0},
        "PE": {"key": "PE", "ltp": 101.0},
    }

    health = adapter.snapshot()

    assert len(calls) == 1
    assert health["runner"]["option_pair_frame_aligned"] is False
    assert health["option_context"]["pair_ready"] is True
    assert health["option_context"]["frame_aligned"] is False
    assert health["option_context"]["frame_received_ns"] == 123456789
    assert health["option_context"]["pair_state"] == "WAITING_FOR_PE"
    assert health["option_context"]["evaluation_usable"] is False
    assert set(health["option_context"]["quotes"]) == {"CE"}


def test_option_pair_context_rejects_skewed_or_mismatched_pe_leg(monkeypatch):
    from time import monotonic_ns, time_ns
    from app.scanner import early_impulse_signal_runner as runner_module
    from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "NFO:NFO:901", "pe_key": "NFO:NFO:902",
    })
    runner.on_session("LIVE", 12, feed_ready=True, connected=True)
    runner.enable()
    received, exchange = monotonic_ns(), time_ns()
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: received + 700_000_000)
    monkeypatch.setattr(runner_module, "time_ns", lambda: exchange + 700_000_000)

    def quote(key, side, recv, exch, *, strike=26000.0, expiry="2026-12-03"):
        return {
            "key": key, "underlying": "NIFTY", "strike": strike, "expiry": expiry,
            "expiry_type": "WEEKLY", "option_type": side, "ltp": 100.0, "bid": 99.0, "ask": 101.0,
            "bid_qty": 10, "ask_qty": 12,
            "received_at_monotonic_ns": recv, "exchange_timestamp_ns": exch,
        }

    runner.on_option_quote(quote("NFO:NFO:901", "CE", received, exchange), 12)
    runner.on_option_quote(quote("NFO:NFO:902", "PE", received + 600_000_000,
                                 exchange + 600_000_000), 12)
    runner._last_result = {
        "direction": "BUY",
        "features": {"option_confirmation": "BUY", "option_pair_available": True},
    }
    skewed = runner.snapshot()
    assert skewed["option_pair_ready"] is False
    assert skewed["option_quote_count"] == 2
    assert skewed["last_result"] is None
    assert skewed["option_pair_refresh"]["invalidation_reasons"] == {
        "NFO:NFO:901": "OPTION_PAIR_RECEIVE_SKEW",
        "NFO:NFO:902": "OPTION_PAIR_RECEIVE_SKEW",
    }

    # Start a fresh pair lifecycle before exercising contract-identity rejection.
    runner.set_option_pair_selection(None)
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "NFO:NFO:901", "pe_key": "NFO:NFO:902",
    })
    runner.on_option_quote(quote("NFO:NFO:901", "CE", received, exchange), 12)
    runner.on_option_quote(quote("NFO:NFO:902", "PE", received + 10_000_000,
                                 exchange + 10_000_000, strike=26100.0), 12)
    assert runner.snapshot()["option_pair_ready"] is False
    assert runner.snapshot()["option_quote_count"] == 1


def test_invalid_leg_refresh_invalidates_cached_pair_until_both_legs_refresh():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 41, feed_ready=True, connected=True)
    runner.enable()

    def quote(key, side, received, exchange, *, bid=99.0, ask=101.0):
        return {
            "key": key, "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY", "option_type": side, "ltp": 100.0,
            "bid": bid, "ask": ask, "bid_qty": 10, "ask_qty": 12,
            "received_at_monotonic_ns": received, "exchange_timestamp_ns": exchange,
        }

    received, exchange = monotonic_ns(), time_ns()
    runner.on_option_quote(quote("CE", "CE", received, exchange), 41)
    runner.on_option_quote(quote("PE", "PE", monotonic_ns(), time_ns()), 41)
    assert runner.snapshot()["option_pair_ready"] is True

    # Status must not retain option confirmation from a pair that is about
    # to be invalidated by a malformed refresh.
    runner._last_result = {
        "direction": "BUY",
        "features": {"option_confirmation": "BUY", "option_pair_available": True},
    }

    # A malformed/crossed refresh must evict the previously valid PE quote.
    runner.on_option_quote(
        quote("PE", "PE", monotonic_ns(), time_ns(), bid=102.0, ask=101.0), 41
    )
    snapshot = runner.snapshot()
    assert snapshot["option_pair_ready"] is False
    assert snapshot["option_quote_count"] == 0
    assert set(snapshot["option_pair_refresh"]["missing_legs"]) == {"CE", "PE"}
    assert snapshot["option_pair_refresh"]["invalidation_reasons"]["PE"] == "CROSSED_BOOK"
    assert snapshot["option_pair_refresh"]["invalidation_reasons"]["CE"] == "PAIR_RESET_AFTER_PE_INVALIDATION"
    assert snapshot["last_result"] is None

    # Revalidation requires fresh CE and PE observations, not just the missing leg.
    refreshed, exchange_refreshed = monotonic_ns(), time_ns()
    runner.on_option_quote(quote("CE", "CE", refreshed, exchange_refreshed), 41)
    runner.on_option_quote(quote("PE", "PE", monotonic_ns(), time_ns()), 41)
    assert runner.snapshot()["option_pair_ready"] is True
    assert runner.snapshot()["option_pair_refresh"]["invalidation_reasons"] == {}


def test_out_of_order_option_refresh_preserves_newer_cached_quote():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 42, feed_ready=True, connected=True)
    runner.enable()
    received, exchange = monotonic_ns(), time_ns()
    base = {
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ltp": 100.0, "bid": 99.0, "ask": 101.0,
        "bid_qty": 10, "ask_qty": 12,
        "received_at_monotonic_ns": received, "exchange_timestamp_ns": exchange,
    }
    runner.on_option_quote({**base, "key": "CE", "option_type": "CE"}, 42)
    runner.on_option_quote({
        **base, "key": "CE", "option_type": "CE",
        "received_at_monotonic_ns": received - 1,
    }, 42)
    snapshot = runner.snapshot()
    assert snapshot["option_quote_count"] == 1
    assert runner._option_quotes["CE"]["ltp"] == 100.0
    assert snapshot["option_pair_ready"] is False
    assert snapshot["option_pair_refresh"]["missing_legs"] == ["PE"]
    assert (
        snapshot["option_pair_refresh"]["invalidation_reasons"]["CE"]
        == "OUT_OF_ORDER_RECEIVE_TIMESTAMP"
    )


def test_option_pair_invalidation_reasons_clear_on_feed_epoch_change():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 43, feed_ready=True, connected=True)
    runner.enable()
    runner.on_option_quote({
        "key": "CE", "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY", "option_type": "CE", "ltp": 100.0,
        "bid": 102.0, "ask": 101.0, "received_at_monotonic_ns": monotonic_ns(),
        "exchange_timestamp_ns": time_ns(),
    }, 43)
    assert runner.snapshot()["option_pair_refresh"]["invalidation_reasons"]["CE"] == "CROSSED_BOOK"

    runner.on_session("LIVE", 44, feed_ready=True, connected=True)
    snapshot = runner.snapshot()
    assert snapshot["option_quote_count"] == 0
    assert snapshot["option_pair_refresh"]["invalidation_reasons"] == {}



def test_option_pair_rejects_expiry_type_mismatch():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 45, feed_ready=True, connected=True)
    runner.enable()
    base = {
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "MONTHLY", "ltp": 100.0, "bid": 99.0, "ask": 101.0,
        "bid_qty": 100, "ask_qty": 100,
        "received_at_monotonic_ns": monotonic_ns(), "exchange_timestamp_ns": time_ns(),
    }
    runner.on_option_quote({**base, "key": "CE", "option_type": "CE"}, 45)
    snapshot = runner.snapshot()
    assert snapshot["option_quote_count"] == 0
    assert snapshot["option_pair_ready"] is False
    assert snapshot["option_pair_refresh"]["invalidation_reasons"]["CE"] == "CONTRACT_IDENTITY_MISMATCH"


def test_option_pair_readiness_rechecks_expiry_type_even_for_cached_quotes():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 46, feed_ready=True, connected=True)
    runner.enable()
    received, exchange = monotonic_ns(), time_ns()
    for key, side, expiry_type in (("CE", "CE", "MONTHLY"), ("PE", "PE", "WEEKLY")):
        runner._option_quotes[key] = {
            "key": key, "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": expiry_type, "option_type": side,
            "ltp": 100.0, "bid": 99.0, "ask": 101.0,
            "received_at_monotonic_ns": received, "exchange_timestamp_ns": exchange,
        }
    assert runner._option_pair_ready_locked(received, exchange) is False



def test_missing_or_invalid_live_ltp_never_falls_back_to_previous_close():
    from time import monotonic_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    for invalid_ltp in (0.0, None, -1.0):
        runner = EarlyImpulseLiveRunner()
        identity = "NSE:NSE:26000"
        runner.configure_roles({
            identity: "spot",
            "NFO:NFO:12345": "future",
            "NSE:NSE:26009": "cross",
        })
        runner.on_session("LIVE", 70, feed_ready=True, connected=True)
        runner.enable()

        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "26000"),
            symbol="NIFTY", instrument_type=InstrumentType.INDEX,
            timestamp_ns=1, ltp=invalid_ltp, close=26000.0,
            bid=25999.0, ask=26001.0, bid_qty=10, ask_qty=10,
        )

        assert runner.on_tick(record, 70, True, monotonic_ns()) is None
        assert runner._history == {}



def test_supervisor_rebinds_local_consumer_when_shared_universe_contracts_rotate(monkeypatch):
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, segment, token, symbol, kind, underlying, **extra):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, segment, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=segment,
            underlying=underlying, **extra,
        )

    spot = descriptor("NSE", "NSE", "26000", "NIFTY", "index", "NIFTY")
    future = descriptor("NFO", "NFO", "98765", "NIFTY-DEC-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    ce = descriptor("NFO", "NFO", "1", "NIFTY26000CE", "option", "NIFTY",
                    strike=26000, option_type="CE", expiry="2026-12-03", expiry_type="WEEKLY")
    pe = descriptor("NFO", "NFO", "2", "NIFTY26000PE", "option", "NIFTY",
                    strike=26000, option_type="PE", expiry="2026-12-03", expiry_type="WEEKLY")

    class Runner:
        def strategy_universe_snapshot(self):
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": 2,
                "active_descriptors": {d.key.value: d for d in (spot, future, cross, ce, pe)},
                "option_descriptors": (ce, pe),
                "latest_spots": {"NIFTY": {"fresh": True, "price": 26010}},
            }

    class Feed:
        stopped = False
        def stop(self):
            self.stopped = True

    class LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(Runner(), LocalFeed())
    old_spot = descriptor("NSE", "NSE", "26000", "NIFTY", "index", "NIFTY")
    old_cross = descriptor("NSE", "NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    adapter._roles = {
        old_spot.key.value: "spot", "NFO:NFO:12345": "future",
        old_cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._desired_enabled = True
    adapter._epoch = 1
    adapter._option_keys = ("NFO:NFO:old-ce", "NFO:NFO:old-pe")
    old_feed = Feed()
    adapter.feed = old_feed
    restarted = []

    def start_again():
        restarted.append(True)
        adapter._roles = {spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross"}
        adapter._option_keys = (ce.key.value, pe.key.value)
        adapter.feed = Feed()
        return {"status": "RUNNING"}

    monkeypatch.setattr(adapter, "_start", start_again)
    result = adapter.reconcile_active_universe()

    assert old_feed.stopped is True
    assert restarted == [True]
    assert result["status"] == "RUNNING"
    assert adapter._roles[future.key.value] == "future"
    assert adapter._option_keys == (ce.key.value, pe.key.value)


def test_supervisor_does_not_churn_consumer_when_spot_snapshot_is_stale(monkeypatch):
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="NIFTY",
    )
    future = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "1"), symbol="NIFTY-FUT",
        instrument_type="future", exchange="NFO", segment="NFO", underlying="NIFTY",
    )
    cross = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"), symbol="BANKNIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="BANKNIFTY",
    )

    class Runner:
        def strategy_universe_snapshot(self):
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": 1,
                "active_descriptors": {d.key.value: d for d in (spot, future, cross)},
                "option_descriptors": (),
                "latest_spots": {"NIFTY": {"fresh": False, "price": 26000}},
            }

    class LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(Runner(), LocalFeed())
    adapter._desired_enabled = True
    adapter.feed = object()
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 1
    called = []
    monkeypatch.setattr(adapter, "_start", lambda: called.append(True))
    result = adapter.reconcile_active_universe()

    assert result["status"] == "RUNNING"
    assert called == []


@pytest.mark.parametrize("selection", [
    {"underlying": "BANKEX", "strike": 26000, "expiry": "2026-12-03",
     "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE"},
    {"underlying": "NIFTY", "strike": True, "expiry": "2026-12-03",
     "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE"},
    {"underlying": "NIFTY", "strike": float("nan"), "expiry": "2026-12-03",
     "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE"},
    {"underlying": "NIFTY", "strike": 26000, "expiry": "",
     "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE"},
    {"underlying": "NIFTY", "strike": 26000, "expiry": "2026-12-03",
     "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "CE"},
])
def test_invalid_option_pair_selection_is_cleared_fail_closed(selection):
    runner = EarlyImpulseLiveRunner()
    runner.set_option_pair_selection(selection)
    assert runner._option_pair_selection is None
    assert runner.snapshot()["option_pair_ready"] is False


def test_option_pair_selection_normalizes_identity_and_trims_contract_keys():
    runner = EarlyImpulseLiveRunner()
    runner.set_option_pair_selection({
        "underlying": " nifty ", "strike": 26000, "expiry": " 2026-12-03 ",
        "expiry_type": " weekly ", "ce_key": " CE ", "pe_key": " PE ",
    })
    assert runner._option_pair_selection == {
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    }



def test_changing_option_underlying_clears_previous_pair_selection():
    runner = EarlyImpulseLiveRunner()
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    assert runner._option_pair_selection["underlying"] == "NIFTY"

    runner.set_option_underlying("BANKNIFTY")

    assert runner._option_underlying == "BANKNIFTY"
    assert runner._option_pair_selection is None
    assert runner.snapshot()["option_pair_ready"] is False


def test_option_pair_selection_must_match_configured_underlying():
    runner = EarlyImpulseLiveRunner()
    runner.set_option_underlying("BANKNIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })

    assert runner._option_pair_selection is None
    assert runner.snapshot()["option_pair_ready"] is False

    runner.set_option_pair_selection({
        "underlying": "BANKNIFTY", "strike": 56000, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "BANK-CE", "pe_key": "BANK-PE",
    })
    assert runner._option_pair_selection["underlying"] == "BANKNIFTY"



def test_atm_pair_rejects_invalid_strikes_and_incomplete_expiry_identity():
    from dataclasses import replace

    valid_ce = _option("1", 26000, "CE")
    valid_pe = _option("2", 26000, "PE")
    invalid = (
        replace(valid_ce, strike=float("nan")),
        replace(valid_pe, expiry_type=""),
    )
    assert select_nearest_atm_pair(invalid, "NIFTY", 26000) is None
    assert select_nearest_atm_pair(
        (replace(valid_ce, strike=True), valid_pe), "NIFTY", 26000
    ) is None


def test_atm_pair_rejects_duplicate_side_instead_of_using_last_descriptor():
    descriptors = (
        _option("1", 26000, "CE"),
        _option("2", 26000, "CE"),
        _option("3", 26000, "PE"),
    )
    assert select_nearest_atm_pair(descriptors, "NIFTY", 26000) is None


def test_atm_pair_rejects_descriptor_exchange_segment_key_mismatch():
    from dataclasses import replace

    ce = _option("1", 26000, "CE")
    pe = _option("2", 26000, "PE")
    mismatched = replace(pe, segment="BFO")
    assert select_nearest_atm_pair((ce, mismatched), "NIFTY", 26000) is None


@pytest.mark.parametrize("spot", [0, -1, float("nan"), float("inf"), True, None])
def test_atm_pair_rejects_invalid_spot_price(spot):
    assert select_nearest_atm_pair(
        (_option("1", 26000, "CE"), _option("2", 26000, "PE")),
        "NIFTY", spot,
    ) is None



def test_atm_pair_rejects_non_nfo_option_contracts_even_when_key_matches_descriptor():
    from dataclasses import replace

    ce = _option("1", 26000, "CE")
    pe = _option("2", 26000, "PE")
    bfo_key = InstrumentKey("BFO", "BFO", "2")
    bfo_pe = replace(
        pe, key=bfo_key, exchange="BFO", segment="BFO",
    )
    assert select_nearest_atm_pair((ce, bfo_pe), "NIFTY", 26000) is None



def test_atm_pair_rejects_mixed_expiry_families_in_shared_universe():
    from dataclasses import replace

    ce = _option("1", 26000, "CE")
    pe = _option("2", 26000, "PE")
    monthly_pe = replace(pe, expiry="2026-12-31", expiry_type="MONTHLY")

    assert select_nearest_atm_pair((ce, monthly_pe), "NIFTY", 26000) is None


def test_removed_atm_pair_is_retired_even_when_spot_is_stale_and_rebind_fails(monkeypatch):
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, segment, token, symbol, kind, underlying, **extra):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, segment, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=segment,
            underlying=underlying, **extra,
        )

    spot = descriptor("NSE", "NSE", "26000", "NIFTY", "index", "NIFTY")
    future = descriptor("NFO", "NFO", "98765", "NIFTY-DEC-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    old_ce = descriptor(
        "NFO", "NFO", "old-ce", "NIFTY26000CE", "option", "NIFTY",
        strike=26000, option_type="CE", expiry="2026-12-03", expiry_type="WEEKLY",
    )
    old_pe = descriptor(
        "NFO", "NFO", "old-pe", "NIFTY26000PE", "option", "NIFTY",
        strike=26000, option_type="PE", expiry="2026-12-03", expiry_type="WEEKLY",
    )

    class Runner:
        def strategy_universe_snapshot(self):
            # The previous option contracts have disappeared from the active
            # universe and the spot is stale, so ATM reselection must wait.
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": 4,
                "active_descriptors": {
                    d.key.value: d for d in (spot, future, cross)
                },
                "option_descriptors": (),
                "latest_spots": {"NIFTY": {"fresh": False, "price": 26000}},
            }

    class OldFeed:
        stopped = False
        def stop(self):
            self.stopped = True

    class LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(Runner(), LocalFeed())
    adapter._desired_enabled = True
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 4
    adapter._option_keys = (old_ce.key.value, old_pe.key.value)
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
            "expiry_type": "WEEKLY", "ce_key": old_ce.key.value, "pe_key": old_pe.key.value,
        }
    }
    adapter.signal_runner.set_option_underlying("NIFTY")
    adapter.signal_runner.set_option_pair_selection(adapter._option_selection["NIFTY"])
    old_feed = OldFeed()
    adapter.feed = old_feed

    def fail_rebind():
        raise RuntimeError("new ATM pair not yet available")

    monkeypatch.setattr(adapter, "_start", fail_rebind)

    with pytest.raises(RuntimeError, match="new ATM pair not yet available"):
        adapter.reconcile_active_universe()

    assert old_feed.stopped is True
    assert adapter.feed is None
    assert adapter._option_keys == ()
    assert adapter._option_selection == {}
    assert adapter.signal_runner.snapshot()["option_pair_ready"] is False
    assert adapter.snapshot()["last_error"].startswith("UNIVERSE_REBIND_FAILED:")



def test_concurrent_recovery_requests_create_only_one_local_consumer():
    import threading
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class LocalFeed:
        def snapshot(self):
            return {"consumer_count": 1, "subscription_count": 5}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), LocalFeed())
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:1": "future",
        "NSE:NSE:26009": "cross",
    }
    entered = threading.Event()
    release = threading.Event()
    calls = []
    outcomes = []

    class Feed:
        def stop(self):
            return None

    def start_once():
        calls.append(True)
        entered.set()
        assert release.wait(timeout=2.0)
        adapter.feed = Feed()
        return {"status": "RUNNING"}

    adapter._start = start_once

    def recover():
        outcomes.append(adapter.recover(1))

    first = threading.Thread(target=recover)
    second = threading.Thread(target=recover)
    first.start()
    assert entered.wait(timeout=1.0)
    second.start()
    release.set()
    first.join(timeout=2.0)
    second.join(timeout=2.0)

    assert not first.is_alive()
    assert not second.is_alive()
    assert len(calls) == 1
    assert len(outcomes) == 2
    assert all(result["status"] == "RUNNING" for result in outcomes)
    assert adapter.feed is not None



def test_stale_generation_callback_does_not_touch_processing_or_latency_metrics():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=_LocalFeed())
    adapter._callback_generation = 12
    processed = []
    adapter._process_record = lambda *args, **kwargs: processed.append(args)

    before = adapter.snapshot()["latency"].copy()
    adapter._on_record_for_generation(object(), generation=11)
    after = adapter.snapshot()["latency"]

    assert processed == []
    assert after == before


def test_live_evaluator_receives_spot_timestamp_from_exact_synchronized_frame(monkeypatch):
    from time import monotonic_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner import early_impulse_signal_runner as runner_module
    from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

    runner = EarlyImpulseLiveRunner()
    roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }
    runner.configure_roles(roles)
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()

    now = monotonic_ns()
    prior_older = {
        key: TimedQuote(key, now - 600_000_000, 99.9)
        for key in roles
    }
    prior = {
        key: TimedQuote(key, now - 300_000_000, 100.0)
        for key in roles
    }
    runner._aligned_history.extend((prior_older, prior))
    runner._last_alignment_signature = tuple(
        (key, now - 300_000_000) for key in roles
    )
    runner._option_pair_selection = {"ce_key": "CE", "pe_key": "PE"}
    frame_spot_time = now
    runner._option_quotes = {
        "CE": {"key": "CE", "received_at_monotonic_ns": frame_spot_time},
        "PE": {"key": "PE", "received_at_monotonic_ns": frame_spot_time},
    }
    monkeypatch.setattr(runner, "_option_pair_ready_locked", lambda *args: True)


    monkeypatch.setattr(runner_module, "build_synchronized_snapshot", lambda *args, **kwargs: {
        "aligned": True,
        "quotes": {
            "NSE:NSE:26000": {"timestamp_ns": frame_spot_time, "price": 100.1},
            "NFO:NFO:12345": {"timestamp_ns": frame_spot_time, "price": 100.2},
            "NSE:NSE:26009": {"timestamp_ns": frame_spot_time, "price": 200.1},
        },
        "observed_skew_ns": 0,
    })
    captured = {}
    monkeypatch.setattr(
        runner_module, "evaluate_market_features",
        lambda features: captured.update(features) or {"eligible": False},
    )

    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=frame_spot_time, ltp=100.1, close=100.1,
        bid=100.0, ask=100.1, bid_qty=10, ask_qty=10, volume=100,
    )
    runner.on_tick(record, 7, True, frame_spot_time)

    assert captured["option_frame_received_ns"] == frame_spot_time
    assert captured["option_quotes"][0]["key"] == "CE"
    assert captured["option_quotes"][1]["key"] == "PE"


def test_status_endpoint_surfaces_option_pair_frame_alignment(monkeypatch):
    from types import SimpleNamespace
    from app.scanner import early_impulse_routes

    runner_snapshot = {
        "enabled": True,
        "fresh_quote_count": 3,
        "stale_quote_count": 0,
        "feed_epoch": 7,
        "last_result": {},
        "option_pair_state": "FRAME_MISALIGNED",
        "option_pair_rejection_reason": "OPTION_PAIR_FRAME_MISALIGNED",
        "option_pair_evaluation_usable": False,
    }
    adapter_snapshot = {
        "runner": runner_snapshot,
        "local_feed": {"consumers": {"early-impulse-pro": {"callback_errors": 0}}},
        "consumer": "early-impulse-pro",
        "option_context": {
            "pair_ready": True,
            "frame_aligned": False,
            "frame_received_ns": 123456789,
            "fresh_quote_count": 2,
        },
    }
    fake_adapter = SimpleNamespace(
        snapshot=lambda: adapter_snapshot,
        signal_runner=SimpleNamespace(
            store=SimpleNamespace(snapshot=lambda: {
                "signal_count": 0, "signals": [], "capacity": 100,
                "suppressed_duplicate_count": 0,
            })
        ),
    )
    monkeypatch.setattr(early_impulse_routes, "_current_adapter", lambda: fake_adapter)

    result = early_impulse_routes.status()

    assert result["option_pair_ready"] is True
    assert result["option_pair_frame_aligned"] is False
    assert result["option_pair_frame_received_ns"] == 123456789
    assert result["option_pair_state"] == "FRAME_MISALIGNED"
    assert result["option_pair_rejection_reason"] == "OPTION_PAIR_FRAME_MISALIGNED"
    assert result["option_pair_evaluation_usable"] is False


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("bid", None, "MISSING_BID"),
        ("ask", None, "MISSING_ASK"),
        ("bid_qty", None, "MISSING_BID_QUANTITY"),
        ("ask_qty", None, "MISSING_ASK_QUANTITY"),
        ("bid_qty", 0, "EMPTY_BOOK_DEPTH"),
        ("ask_qty", 0, "EMPTY_BOOK_DEPTH"),
    ],
)
def test_option_quote_cache_rejects_incomplete_or_empty_top_of_book(field, value, reason):
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "CE", "pe_key": "PE",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()
    quote = {
        "key": "CE", "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY", "option_type": "CE",
        "received_at_monotonic_ns": monotonic_ns(),
        "exchange_timestamp_ns": time_ns(),
        "ltp": 100.0, "bid": 99.0, "ask": 101.0,
        "bid_qty": 10, "ask_qty": 12,
    }
    quote[field] = value
    if reason == "EMPTY_BOOK_DEPTH":
        quote["bid_qty"] = 0
        quote["ask_qty"] = 0

    runner.on_option_quote(quote, 7)

    assert runner.snapshot()["option_quote_count"] == 0
    assert runner.snapshot()["option_pair_ready"] is False
    assert runner.snapshot()["option_pair_refresh"]["invalidation_reasons"]["CE"] == reason


def test_live_evaluator_reports_unselected_option_pair_without_crashing(monkeypatch):
    from time import monotonic_ns
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner import early_impulse_signal_runner as runner_module
    from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

    runner = EarlyImpulseLiveRunner()
    roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }
    runner.configure_roles(roles)
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()
    now = monotonic_ns()
    prior_older = {key: TimedQuote(key, now - 600_000_000, 99.9) for key in roles}
    prior = {key: TimedQuote(key, now - 300_000_000, 100.0) for key in roles}
    runner._aligned_history.extend((prior_older, prior))
    runner._last_alignment_signature = tuple((key, now - 300_000_000) for key in roles)

    monkeypatch.setattr(runner_module, "build_synchronized_snapshot", lambda *args, **kwargs: {
        "aligned": True,
        "quotes": {
            "NSE:NSE:26000": {"timestamp_ns": now, "price": 100.1},
            "NFO:NFO:12345": {"timestamp_ns": now, "price": 100.2},
            "NSE:NSE:26009": {"timestamp_ns": now, "price": 200.1},
        },
        "observed_skew_ns": 0,
    })
    captured = {}
    monkeypatch.setattr(
        runner_module, "evaluate_market_features",
        lambda features: captured.update(features) or {"eligible": False},
    )
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=now, ltp=100.1, close=100.1,
        bid=100.0, ask=100.1, bid_qty=10, ask_qty=10, volume=100,
    )

    runner.on_tick(record, 7, True, now)

    assert captured["option_quotes"] == ()
    assert captured["option_rejection_reasons"]["pair"] == "OPTION_PAIR_NOT_SELECTED"



def test_adapter_fresh_option_quote_count_excludes_invalid_and_stale_books():
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), LocalFeed())
    now_mono, now_wall = monotonic_ns(), time_ns()

    def quote(key, *, age_ns=0, bid=99.0, ask=101.0, bid_qty=10, ask_qty=10):
        return {
            "key": key, "ltp": 100.0, "bid": bid, "ask": ask,
            "bid_qty": bid_qty, "ask_qty": ask_qty,
            "received_at_monotonic_ns": now_mono - age_ns,
            "exchange_timestamp_ns": now_wall - age_ns,
        }

    adapter._option_quotes = {
        "VALID": quote("VALID"),
        "INVALID": quote("INVALID", bid=102.0, ask=101.0),
        "STALE": quote("STALE", age_ns=3_000_000_000),
    }
    adapter.signal_runner._option_invalidation_reasons = {
        "INVALID": "CROSSED_BOOK",
    }

    context = adapter.snapshot()["option_context"]

    assert context["fresh_quote_count"] == 1
    assert context["invalid_quote_count"] == 1

@pytest.mark.parametrize(("field", "value"), [
    ("ltp", float("inf")),
    ("bid", float("inf")),
    ("ask", float("inf")),
    ("bid_qty", float("inf")),
    ("ask_qty", float("inf")),
    ("ltp", float("nan")),
    ("bid", float("nan")),
    ("ask", float("nan")),
    ("bid_qty", float("nan")),
    ("ask_qty", float("nan")),
])
def test_adapter_fresh_option_quote_count_excludes_non_finite_book_values(field, value):
    from time import monotonic_ns, time_ns
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(object(), LocalFeed())
    quote = {
        "key": "NONFINITE", "ltp": 100.0, "bid": 99.0, "ask": 101.0,
        "bid_qty": 10, "ask_qty": 10,
        "received_at_monotonic_ns": monotonic_ns(),
        "exchange_timestamp_ns": time_ns(),
    }
    quote[field] = value
    adapter._option_quotes = {"NONFINITE": quote}

    assert adapter.snapshot()["option_context"]["fresh_quote_count"] == 0


def test_adapter_runner_epoch_guard_rejects_stale_commit_generation():
    from threading import RLock
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Runner:
        def __init__(self):
            self._lock = RLock()
            self._generation_lock = RLock()
            self._run_generation = 12

        def readiness_snapshot(self):
            with self._lock:
                return {"run_generation": self._run_generation}

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), local_feed=_LocalFeed())

    with adapter._runner_epoch_guard(11) as current:
        assert current is False
    with adapter._runner_epoch_guard(12) as current:
        assert current is True


def test_adapter_runner_epoch_guard_serializes_commit_with_restart_generation():
    from threading import Event, RLock, Thread
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Runner:
        def __init__(self):
            self._lock = RLock()
            self._generation_lock = RLock()
            self._run_generation = 20

        def readiness_snapshot(self):
            with self._lock:
                return {"run_generation": self._run_generation}

    class _LocalFeed:
        def snapshot(self):
            return {}

    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed=_LocalFeed())
    attempted = Event()
    completed = Event()

    def restart():
        attempted.set()
        with runner._generation_lock:
            runner._run_generation += 1
        completed.set()

    with adapter._runner_epoch_guard(20) as current:
        assert current is True
        # The guard owns the exact lock that Shared Runner uses for epoch bumps.
        # RLock is intentionally re-entrant for the current thread; the
        # worker-thread assertion below verifies cross-thread exclusion.
        worker = Thread(target=restart)
        worker.start()
        assert attempted.wait(1.0)
        # The generation bump cannot cross the guarded commit boundary.
        assert not completed.wait(0.05)

    worker.join(timeout=1.0)
    assert completed.is_set()
    assert runner._run_generation == 21
    with adapter._runner_epoch_guard(20) as current:
        assert current is False


def test_reconcile_discards_snapshot_when_runner_epoch_changes_before_commit(monkeypatch):
    from threading import RLock
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Runner:
        def __init__(self):
            self._generation_lock = RLock()
            self._run_generation = 6

        def strategy_universe_snapshot(self):
            # Simulate a snapshot that became stale before reconciliation's
            # mutation boundary (for example, ON/OFF overtook the supervisor).
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "run_generation": 5,
                "active_descriptors": {},
                "option_descriptors": (),
                "latest_spots": {"NIFTY": {"fresh": False, "price": 26000}},
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    class _Feed:
        stopped = False

        def stop(self):
            self.stopped = True

    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, _LocalFeed())
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:1": "future",
        "NSE:NSE:26009": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 4
    old_feed = _Feed()
    adapter.feed = old_feed
    callback_generation = adapter._callback_generation
    monkeypatch.setattr(adapter, "_resolve_active_roles", lambda _active: dict(adapter._roles))
    started = []
    monkeypatch.setattr(adapter, "_start", lambda: started.append(True))

    result = adapter.reconcile_active_universe()

    assert result["status"] == "RUNNING"
    assert adapter.feed is old_feed
    assert old_feed.stopped is False
    assert adapter._callback_generation == callback_generation
    assert started == []


def test_reconcile_retires_local_consumer_when_shared_runner_is_off():
    from threading import RLock
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    class _Runner:
        def __init__(self):
            self._generation_lock = RLock()
            self._run_generation = 10

        def strategy_universe_snapshot(self):
            return {
                "enabled": False,
                "initial_option_bootstrap_done": False,
                "run_generation": 10,
                "active_descriptors": {},
                "option_descriptors": (),
                "latest_spots": {},
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    class _Feed:
        stopped = False

        def stop(self):
            self.stopped = True

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    adapter._desired_enabled = True
    adapter.feed = _Feed()
    adapter._epoch = 10
    adapter._option_keys = ("NFO:NFO:old-ce", "NFO:NFO:old-pe")
    adapter._option_quotes = {"NFO:NFO:old-ce": {"ltp": 100.0}}
    adapter._option_cumulative = {"NFO:NFO:old-ce": {"volume": 20}}
    old_feed = adapter.feed

    result = adapter.reconcile_active_universe()

    assert result["status"] == "STOPPED"
    assert old_feed.stopped is True
    assert adapter.feed is None
    assert adapter._epoch is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert result["last_error"].startswith("SHARED_RUNNER_NOT_READY")


def test_recovery_does_not_resurrect_feed_when_operator_turns_off_mid_start(monkeypatch):
    import threading
    import time
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    adapter = EarlyImpulseSharedRunnerAdapter(object(), local_feed=object())
    adapter._desired_enabled = True
    start_entered = threading.Event()
    release_start = threading.Event()
    feed_stopped = threading.Event()
    outcomes = []

    class _Feed:
        def stop(self):
            feed_stopped.set()

    feed = _Feed()

    def blocked_start():
        start_entered.set()
        assert release_start.wait(2.0)
        adapter.feed = feed
        return {"status": "RUNNING"}

    monkeypatch.setattr(adapter, "_start", blocked_start)

    def recover():
        try:
            adapter.recover(max_attempts=3)
            outcomes.append("returned")
        except RuntimeError as exc:
            outcomes.append(str(exc))

    recovery_thread = threading.Thread(target=recover)
    recovery_thread.start()
    assert start_entered.wait(1.0)

    stop_thread = threading.Thread(target=adapter.stop)
    stop_thread.start()
    deadline = time.monotonic() + 1.0
    while adapter.snapshot()["desired_enabled"] and time.monotonic() < deadline:
        time.sleep(0.005)
    assert adapter.snapshot()["desired_enabled"] is False

    release_start.set()
    recovery_thread.join(timeout=2.0)
    stop_thread.join(timeout=2.0)

    assert not recovery_thread.is_alive()
    assert not stop_thread.is_alive()
    assert outcomes == ["Early Impulse was disabled; recovery cancelled"]
    assert feed_stopped.is_set()
    snapshot = adapter.snapshot()
    assert snapshot["status"] == "STOPPED"
    assert snapshot["desired_enabled"] is False
    assert snapshot["recovery"]["attempts_total"] == 1
    assert snapshot["recovery"]["failures_total"] == 0


def test_start_rejects_local_consumer_if_runner_restarts_during_feed_registration(monkeypatch):
    from threading import RLock
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, token, symbol, kind, underlying, *, strike=None, side=None):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, exchange, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=exchange,
            underlying=underlying, strike=strike, option_type=side,
            expiry="2026-12-03" if kind == "option" else None,
            expiry_type="WEEKLY" if kind == "option" else None,
        )

    spot = descriptor("NSE", "26000", "NIFTY", "index", "NIFTY")
    future = descriptor("NFO", "12345", "NIFTY-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    ce = descriptor("NFO", "901", "NIFTY-CE", "option", "NIFTY", strike=26000, side="CE")
    pe = descriptor("NFO", "902", "NIFTY-PE", "option", "NIFTY", strike=26000, side="PE")

    class _Runner:
        def __init__(self):
            self._generation_lock = RLock()
            self._run_generation = 44

        def strategy_universe_snapshot(self):
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": self._run_generation,
                "active_descriptors": {
                    item.key.value: item for item in (spot, future, cross, ce, pe)
                },
                "option_descriptors": (ce, pe),
                "latest_spots": {"NIFTY": {"price": 26001.0, "fresh": True}},
            }

    class _LocalFeed:
        cleared = False

        def snapshot(self):
            return {}

        def clear_consumer(self, _consumer):
            self.cleared = True

    runner = _Runner()
    local_feed = _LocalFeed()

    class _Feed:
        def __init__(self, _consumer, *, manager, warm_start):
            self.started = False

        def start(self, _descriptors, _callback):
            self.started = True
            with runner._generation_lock:
                runner._run_generation += 1

        def stop(self):
            self.started = False

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _Feed)
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }

    with pytest.raises(RuntimeError, match="generation changed during Early Impulse feed start"):
        adapter.start()

    assert local_feed.cleared is True
    assert adapter.feed is None
    assert adapter._epoch is None
    assert adapter._option_keys == ()
    assert adapter.signal_runner.snapshot()["enabled"] is False

def test_start_rejects_same_generation_option_expiry_rollover_during_feed_registration(monkeypatch):
    from threading import RLock
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, token, symbol, kind, underlying, *, strike=None, side=None, expiry=None):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, exchange, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=exchange,
            underlying=underlying, strike=strike, option_type=side,
            expiry=expiry or ("2026-12-03" if kind == "option" else None),
            expiry_type="WEEKLY" if kind == "option" else None,
        )

    spot = descriptor("NSE", "26000", "NIFTY", "index", "NIFTY")
    future = descriptor("NFO", "12345", "NIFTY-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    old_ce = descriptor("NFO", "901", "NIFTY-OLD-CE", "option", "NIFTY", strike=26000, side="CE")
    old_pe = descriptor("NFO", "902", "NIFTY-OLD-PE", "option", "NIFTY", strike=26000, side="PE")
    new_ce = descriptor("NFO", "901", "NIFTY-NEW-CE", "option", "NIFTY", strike=26000, side="CE", expiry="2026-12-10")
    new_pe = descriptor("NFO", "902", "NIFTY-NEW-PE", "option", "NIFTY", strike=26000, side="PE", expiry="2026-12-10")

    class _Runner:
        def __init__(self):
            self._lock = RLock()
            self._generation_lock = RLock()
            self._run_generation = 51
            self.options = (old_ce, old_pe)
            self.snapshot_lock_ownership = []

        def strategy_universe_snapshot(self):
            # The first snapshot selects the initial pair. The final snapshot
            # after feed registration must hold the state lock through commit.
            self.snapshot_lock_ownership.append(self._lock._is_owned())
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": self._run_generation,
                "active_descriptors": {
                    item.key.value: item for item in (spot, future, cross, *self.options)
                },
                "option_descriptors": self.options,
                "latest_spots": {"NIFTY": {"price": 26001.0, "fresh": True}},
            }

    class _LocalFeed:
        cleared = False

        def snapshot(self):
            return {}

        def clear_consumer(self, _consumer):
            self.cleared = True

    runner = _Runner()
    local_feed = _LocalFeed()

    feeds = []

    class _Feed:
        def __init__(self, _consumer, *, manager, warm_start):
            self.started = False
            feeds.append(self)

        def start(self, _descriptors, _callback):
            self.started = True
            # Expiry rotation changes the option universe without an ON/OFF
            # restart, so run_generation deliberately remains unchanged.
            with runner._lock:
                runner.options = (new_ce, new_pe)

        def stop(self):
            self.started = False

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _Feed)
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }

    with pytest.raises(RuntimeError, match="option universe changed during Early Impulse feed start"):
        adapter.start()

    assert runner._run_generation == 51
    assert runner.snapshot_lock_ownership == [False, True]
    assert feeds and feeds[0].started is False
    assert local_feed.cleared is True
    assert adapter.feed is None
    assert adapter._epoch is None
    assert adapter._option_keys == ()
    assert adapter.signal_runner.snapshot()["enabled"] is False

def test_reconcile_detects_expiry_change_when_broker_reuses_both_option_tokens(monkeypatch):
    from threading import RLock
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def descriptor(exchange, token, symbol, kind, underlying, *, strike=None, side=None, expiry=None):
        return InstrumentDescriptor(
            key=InstrumentKey(exchange, exchange, token), symbol=symbol,
            instrument_type=kind, exchange=exchange, segment=exchange,
            underlying=underlying, strike=strike, option_type=side,
            expiry=expiry or ("2026-12-03" if kind == "option" else None),
            expiry_type="WEEKLY" if kind == "option" else None,
        )

    spot = descriptor("NSE", "26000", "NIFTY", "index", "NIFTY")
    future = descriptor("NFO", "12345", "NIFTY-FUT", "future", "NIFTY")
    cross = descriptor("NSE", "26009", "BANKNIFTY", "index", "BANKNIFTY")
    new_ce = descriptor("NFO", "901", "NIFTY-NEW-CE", "option", "NIFTY", strike=26000, side="CE", expiry="2026-12-10")
    new_pe = descriptor("NFO", "902", "NIFTY-NEW-PE", "option", "NIFTY", strike=26000, side="PE", expiry="2026-12-10")

    class _Runner:
        def __init__(self):
            self._lock = RLock()
            self._generation_lock = RLock()
            self._run_generation = 8

        def strategy_universe_snapshot(self):
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": 8,
                "active_descriptors": {
                    item.key.value: item for item in (spot, future, cross, new_ce, new_pe)
                },
                "option_descriptors": (new_ce, new_pe),
                "latest_spots": {"NIFTY": {"price": 26001.0, "fresh": True}},
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    class _Feed:
        stopped = False

        def stop(self):
            self.stopped = True

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    adapter._desired_enabled = True
    adapter._roles = {
        spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"), "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 8
    adapter._option_keys = (new_ce.key.value, new_pe.key.value)
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "ce_key": new_ce.key.value, "pe_key": new_pe.key.value,
        }
    }
    old_feed = _Feed()
    adapter.feed = old_feed
    monkeypatch.setattr(adapter, "_resolve_active_roles", lambda _active: dict(adapter._roles))
    starts = []
    monkeypatch.setattr(adapter, "_start", lambda: starts.append(True) or {"status": "RUNNING"})

    result = adapter.reconcile_active_universe()

    assert result["status"] == "RUNNING"
    assert old_feed.stopped is True
    assert starts == [True]


def test_option_universe_guard_rejects_queued_old_expiry_tick_with_reused_token():
    from threading import RLock
    from types import SimpleNamespace
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    new_ce = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "901"), symbol="NIFTY-NEW-CE",
        instrument_type="option", exchange="NFO", segment="NFO",
        underlying="NIFTY", strike=26000.0, option_type="CE",
        expiry="2026-12-10", expiry_type="WEEKLY",
    )
    new_pe = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "902"), symbol="NIFTY-NEW-PE",
        instrument_type="option", exchange="NFO", segment="NFO",
        underlying="NIFTY", strike=26000.0, option_type="PE",
        expiry="2026-12-10", expiry_type="WEEKLY",
    )

    class _Runner:
        def __init__(self):
            self._lock = RLock()

        def strategy_universe_snapshot(self):
            return {
                "enabled": True, "initial_option_bootstrap_done": True,
                "option_descriptors": (new_ce, new_pe),
                "latest_spots": {"NIFTY": {"price": 26001.0, "fresh": True}},
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    adapter._option_keys = (new_ce.key.value, new_pe.key.value)
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 26000.0,
            "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "ce_key": new_ce.key.value, "pe_key": new_pe.key.value,
        }
    }
    queued_old_ce = SimpleNamespace(
        instrument=SimpleNamespace(value=new_ce.key.value),
        underlying="NIFTY", strike=26000.0, option_type="CE",
        expiry="2026-12-03", expiry_type="WEEKLY",
    )

    with adapter._current_option_universe_guard(queued_old_ce) as current:
        assert current is False




def test_delayed_option_refresh_does_not_evict_newer_cached_quote(monkeypatch):
    from time import monotonic_ns, time_ns
    from app.scanner import early_impulse_signal_runner as runner_module

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 17, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "NFO:NFO:901", "pe_key": "NFO:NFO:902",
    })

    base_mono, base_wall = monotonic_ns(), time_ns()
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: base_mono + 30_000_000)
    monkeypatch.setattr(runner_module, "time_ns", lambda: base_wall + 30_000_000)

    def quote(key, side, received_ns, exchange_ns, ltp):
        return {
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03",
            "expiry_type": "WEEKLY", "received_at_monotonic_ns": received_ns,
            "exchange_timestamp_ns": exchange_ns, "ltp": ltp,
            "bid": ltp - 0.5, "ask": ltp + 0.5,
            "bid_qty": 10, "ask_qty": 12,
        }

    ce_key, pe_key = "NFO:NFO:901", "NFO:NFO:902"
    runner.on_option_quote(quote(ce_key, "CE", base_mono, base_wall, 100.0), 17)
    runner.on_option_quote(quote(pe_key, "PE", base_mono + 10_000_000, base_wall + 10_000_000, 101.0), 17)
    accepted_ce = dict(runner._option_quotes[ce_key])

    # A later callback carrying an older exchange frame is out of order.
    runner.on_option_quote(
        quote(ce_key, "CE", base_mono + 20_000_000, base_wall - 20_000_000, 99.0), 17
    )

    assert runner._option_quotes[ce_key] == accepted_ce
    assert runner._option_invalidation_reasons[ce_key] == "OUT_OF_ORDER_EXCHANGE_TIMESTAMP"
    assert runner._option_pair_ready_locked(
        base_mono + 30_000_000, base_wall + 30_000_000
    ) is True


def test_out_of_order_receive_refresh_does_not_evict_newer_cached_quote():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 18, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "NFO:NFO:911", "pe_key": "NFO:NFO:912",
    })
    now_mono, now_wall = monotonic_ns(), time_ns()
    quote = {
        "key": "NFO:NFO:911", "underlying": "NIFTY", "option_type": "CE",
        "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "received_at_monotonic_ns": now_mono, "exchange_timestamp_ns": now_wall,
        "ltp": 100.0, "bid": 99.5, "ask": 100.5, "bid_qty": 10, "ask_qty": 10,
    }
    runner.on_option_quote(quote, 18)
    accepted = dict(runner._option_quotes["NFO:NFO:911"])
    delayed = dict(quote, received_at_monotonic_ns=now_mono - 1_000_000,
                   exchange_timestamp_ns=now_wall - 1_000_000, ltp=98.0)
    runner.on_option_quote(delayed, 18)

    assert runner._option_quotes["NFO:NFO:911"] == accepted
    assert runner._option_invalidation_reasons["NFO:NFO:911"] == "OUT_OF_ORDER_RECEIVE_TIMESTAMP"



@pytest.mark.parametrize("first_side", ["CE", "PE"])
def test_option_pair_waits_when_second_leg_arrives_outside_synchronization_window(monkeypatch, first_side):
    from app.scanner import early_impulse_signal_runner as runner_module

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=100.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 27, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "NFO:NFO:921", "pe_key": "NFO:NFO:922",
    })

    base_mono, base_wall = 10_000_000_000, 20_000_000_000
    clock = {"mono": base_mono + 300_000_000, "wall": base_wall + 300_000_000}
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: clock["mono"])
    monkeypatch.setattr(runner_module, "time_ns", lambda: clock["wall"])

    def make_quote(side, received, exchanged):
        key = "NFO:NFO:921" if side == "CE" else "NFO:NFO:922"
        return {
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": received, "exchange_timestamp_ns": exchanged,
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
        }

    second_side = "PE" if first_side == "CE" else "CE"
    first_received = base_mono if first_side == "CE" else base_mono + 200_000_000
    second_received = base_mono + 200_000_000 if first_side == "CE" else base_mono
    first_exchange = base_wall if first_side == "CE" else base_wall + 200_000_000
    second_exchange = base_wall + 200_000_000 if first_side == "CE" else base_wall

    runner.on_option_quote(make_quote(first_side, first_received, first_exchange), 27)
    runner.on_option_quote(make_quote(second_side, second_received, second_exchange), 27)

    assert runner.snapshot()["option_quote_count"] == 2
    assert runner._option_pair_ready_locked(clock["mono"], clock["wall"]) is False
    assert runner.snapshot()["option_pair_ready"] is False


def test_option_pair_must_align_to_current_underlying_frame_not_only_each_other(monkeypatch):
    from app.scanner import early_impulse_signal_runner as runner_module

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=100.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 28, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "NFO:NFO:931", "pe_key": "NFO:NFO:932",
    })

    now_mono, now_wall = 30_000_000_000, 40_000_000_000
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: now_mono)
    monkeypatch.setattr(runner_module, "time_ns", lambda: now_wall)

    for key, side, offset in (
        ("NFO:NFO:931", "CE", 0),
        ("NFO:NFO:932", "PE", 20_000_000),
    ):
        runner.on_option_quote({
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": now_mono - 180_000_000 + offset,
            "exchange_timestamp_ns": now_wall - 180_000_000 + offset,
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
        }, 28)

    assert runner._option_pair_ready_locked(now_mono, now_wall) is True
    # The two option legs agree with each other, but both belong to a frame
    # that is too old relative to the current spot/future/cross confirmation.
    assert runner._option_pair_frame_aligned_locked(
        now_mono, now_mono, now_wall
    ) is False


@pytest.mark.parametrize("invalid_side", ["CE", "PE"])
def test_invalid_option_refresh_resets_entire_pair_and_requires_both_legs_again(monkeypatch, invalid_side):
    from time import monotonic_ns, time_ns
    from app.scanner import early_impulse_signal_runner as runner_module

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 41, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    ce_key, pe_key = "NFO:NFO:941", "NFO:NFO:942"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": ce_key, "pe_key": pe_key,
    })

    base_mono, base_wall = monotonic_ns(), time_ns()
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: base_mono + 500_000_000)
    monkeypatch.setattr(runner_module, "time_ns", lambda: base_wall + 500_000_000)

    def make_quote(side, offset=0, *, invalid=False):
        key = ce_key if side == "CE" else pe_key
        item = {
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": base_mono + offset,
            "exchange_timestamp_ns": base_wall + offset,
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
        }
        if invalid:
            item["ask"] = 0
        return item

    runner.on_option_quote(make_quote("CE", 10_000_000), 41)
    runner.on_option_quote(make_quote("PE", 20_000_000), 41)
    assert runner._option_pair_ready_locked(
        base_mono + 500_000_000, base_wall + 500_000_000
    ) is True

    runner.on_option_quote(
        make_quote(invalid_side, 30_000_000, invalid=True), 41
    )
    state = runner.snapshot()
    assert state["option_quote_count"] == 0
    assert state["option_pair_ready"] is False
    assert set(state["option_pair_refresh"]["missing_legs"]) == {"CE", "PE"}
    invalid_key = ce_key if invalid_side == "CE" else pe_key
    assert state["option_pair_refresh"]["invalidation_reasons"][invalid_key] == "INVALID_ASK"

    # A single recovered leg cannot borrow the opposite leg from before the
    # invalidation; the pair remains unavailable until both have refreshed.
    runner.on_option_quote(make_quote(invalid_side, 40_000_000), 41)
    assert runner.snapshot()["option_quote_count"] == 1
    assert runner.snapshot()["option_pair_ready"] is False

    other_side = "PE" if invalid_side == "CE" else "CE"
    runner.on_option_quote(make_quote(other_side, 50_000_000), 41)
    recovered = runner.snapshot()
    assert recovered["option_quote_count"] == 2
    assert recovered["option_pair_ready"] is True
    assert recovered["option_pair_refresh"]["missing_legs"] == []


@pytest.mark.parametrize("expired_side", ["CE", "PE"])
def test_expired_option_leg_retires_pair_and_recovers_without_scanner_restart(monkeypatch, expired_side):
    from time import monotonic_ns, time_ns
    from app.scanner import early_impulse_signal_runner as runner_module

    runner = EarlyImpulseLiveRunner(max_age_seconds=0.5, max_skew_ms=250.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 42, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    ce_key, pe_key = "NFO:NFO:951", "NFO:NFO:952"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": ce_key, "pe_key": pe_key,
    })

    base_mono, base_wall = monotonic_ns(), time_ns()
    clock = {"mono": base_mono + 200_000_000, "wall": base_wall + 200_000_000}
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: clock["mono"])
    monkeypatch.setattr(runner_module, "time_ns", lambda: clock["wall"])

    def make_quote(side, received, exchanged):
        return {
            "key": ce_key if side == "CE" else pe_key,
            "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": received, "exchange_timestamp_ns": exchanged,
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
        }

    ce_offset = 0 if expired_side == "CE" else 200_000_000
    pe_offset = 200_000_000 if expired_side == "CE" else 0
    runner.on_option_quote(
        make_quote("CE", base_mono + ce_offset, base_wall + ce_offset), 42
    )
    runner.on_option_quote(
        make_quote("PE", base_mono + pe_offset, base_wall + pe_offset), 42
    )
    assert runner.snapshot()["option_pair_ready"] is True

    # Move beyond the pair's freshness budget while the opposite quote is
    # still individually fresh. Readiness inspection must atomically retire
    # both cached legs rather than keep a half-expired pair resident.
    clock["mono"] = base_mono + 600_000_000
    clock["wall"] = base_wall + 600_000_000
    state = runner.snapshot()
    assert state["option_pair_ready"] is False
    assert state["option_quote_count"] == 0
    assert set(state["option_pair_refresh"]["missing_legs"]) == {"CE", "PE"}
    # The status snapshot must not retain local references to quotes that its
    # readiness check just expired and removed from the cache.
    assert state["option_pair_refresh"]["ce_age"] is None
    assert state["option_pair_refresh"]["pe_age"] is None
    assert state["option_pair_state"] == "WAITING_FOR_BOTH_LEGS"
    assert state["option_pair_evaluation_usable"] is False
    expired_key = ce_key if expired_side == "CE" else pe_key
    assert state["option_pair_refresh"]["invalidation_reasons"][expired_key] in {
        "STALE_OR_FUTURE_RECEIVE_TIMESTAMP",
        "STALE_OR_FUTURE_EXCHANGE_TIMESTAMP",
    }

    # A fresh quote for only the opposite leg is insufficient. The second
    # post-expiry quote restores the pair without disabling/re-enabling runner.
    fresh_base = clock["mono"] - 20_000_000
    fresh_wall = clock["wall"] - 20_000_000
    other_side = "PE" if expired_side == "CE" else "CE"
    runner.on_option_quote(make_quote(other_side, fresh_base, fresh_wall), 42)
    assert runner.snapshot()["option_quote_count"] == 1
    assert runner.snapshot()["option_pair_ready"] is False

    runner.on_option_quote(
        make_quote(expired_side, fresh_base + 5_000_000, fresh_wall + 5_000_000), 42
    )
    recovered = runner.snapshot()
    assert recovered["enabled"] is True
    assert recovered["option_quote_count"] == 2
    assert recovered["option_pair_ready"] is True


def test_option_pair_rejects_cross_consumer_generation_quotes():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 77, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    ce_key, pe_key = "NFO:NFO:971", "NFO:NFO:972"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": ce_key, "pe_key": pe_key,
    })
    received, exchange = monotonic_ns(), time_ns()

    def quote(key, side, offset, generation):
        return {
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": received + offset,
            "exchange_timestamp_ns": exchange + offset,
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
            "feed_epoch": 77, "consumer_generation": generation,
        }

    runner.on_option_quote(quote(ce_key, "CE", 0, 12), 77)
    runner.on_option_quote(quote(pe_key, "PE", 1_000_000, 13), 77)
    state = runner.snapshot()

    assert state["option_pair_ready"] is False
    assert state["option_quote_count"] == 0
    assert state["option_pair_refresh"]["missing_legs"] == ["CE", "PE"]
    assert state["option_pair_refresh"]["invalidation_reasons"] == {
        ce_key: "OPTION_PAIR_CONSUMER_GENERATION_MISMATCH",
        pe_key: "OPTION_PAIR_CONSUMER_GENERATION_MISMATCH",
    }


def test_option_quote_rejects_feed_epoch_provenance_mismatch():
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 78, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    ce_key, pe_key = "NFO:NFO:981", "NFO:NFO:982"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": ce_key, "pe_key": pe_key,
    })
    now_mono, now_wall = monotonic_ns(), time_ns()
    runner.on_option_quote({
        "key": ce_key, "underlying": "NIFTY", "option_type": "CE",
        "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "received_at_monotonic_ns": now_mono, "exchange_timestamp_ns": now_wall,
        "ltp": 100.0, "bid": 99.5, "ask": 100.5,
        "bid_qty": 10, "ask_qty": 10,
        "feed_epoch": 79, "consumer_generation": 14,
    }, 78)
    state = runner.snapshot()
    assert state["option_quote_count"] == 0
    assert state["option_pair_ready"] is False
    assert state["option_pair_refresh"]["invalidation_reasons"][ce_key] == "FEED_EPOCH_PROVENANCE_MISMATCH"


def test_role_binding_rejects_noncanonical_exchange_or_segment_metadata():
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"), symbol="NIFTY",
        instrument_type="index", exchange="BSE", segment="BSE", underlying="NIFTY",
    )
    future = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "12345"), symbol="NIFTY-FUT",
        instrument_type="future", exchange="NFO", segment="NFO", underlying="NIFTY",
    )
    cross = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"), symbol="BANKNIFTY",
        instrument_type="index", exchange="NSE", segment="NSE", underlying="BANKNIFTY",
    )

    class Runner:
        def strategy_universe_snapshot(self):
            return {"active_descriptors": {
                spot.key.value: spot, future.key.value: future, cross.key.value: cross,
            }}

    adapter = EarlyImpulseSharedRunnerAdapter(Runner(), local_feed=object())
    with pytest.raises(ValueError, match="canonical instrument key"):
        adapter.configure_roles({
            spot.key.value: "spot", future.key.value: "future", cross.key.value: "cross",
        })

    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    with pytest.raises(RuntimeError, match="expected one active index, found 0"):
        adapter._resolve_active_roles({
            spot.key.value: spot, future.key.value: future, cross.key.value: cross,
        })



def test_switching_option_underlying_clears_token_reused_quote_and_oi_baselines():
    from dataclasses import replace
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    nifty_pair = (_option("shared-ce", 26000, "CE"), _option("shared-pe", 26000, "PE"))
    bank_pair = tuple(
        replace(item, underlying="BANKNIFTY", strike=56000.0, expiry="2026-12-31",
                expiry_type="MONTHLY", symbol=f"BANKNIFTY26123156000{item.option_type}")
        for item in nifty_pair
    )

    class _Runner:
        def __init__(self):
            self.universe = {
                "latest_spots": {
                    "NIFTY": {"price": 26000.0, "fresh": True},
                    "BANKNIFTY": {"price": 56000.0, "fresh": True},
                },
                "option_descriptors": nifty_pair,
            }

        def strategy_universe_snapshot(self):
            return self.universe

    class _LocalFeed:
        def snapshot(self):
            return {}

    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, _LocalFeed())
    assert adapter._select_atm_option_descriptors("NIFTY") == nifty_pair
    adapter._option_quotes["NFO:NFO:shared-ce"] = {"oi": 123, "oi_delta": -7}
    adapter._option_cumulative["NFO:NFO:shared-ce"] = {"volume": 900, "oi": 123}

    # Simulate a broker token reused for a different underlying contract.
    runner.universe["option_descriptors"] = bank_pair
    selected = adapter._select_atm_option_descriptors("BANKNIFTY")

    assert tuple(item.underlying for item in selected) == ("BANKNIFTY", "BANKNIFTY")
    assert {item.key.value for item in selected} == {
        "NFO:NFO:shared-ce", "NFO:NFO:shared-pe",
    }
    assert adapter._option_selection == {
        "BANKNIFTY": {
            "underlying": "BANKNIFTY", "strike": 56000.0,
            "expiry": "2026-12-31", "expiry_type": "MONTHLY",
            "ce_key": "NFO:NFO:shared-ce", "pe_key": "NFO:NFO:shared-pe",
        }
    }
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner._option_pair_selection["underlying"] == "BANKNIFTY"


def test_missing_new_underlying_spot_retires_previous_underlying_option_state():
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    pair = (_option("nifty-ce", 26000, "CE"), _option("nifty-pe", 26000, "PE"))

    class _Runner:
        def strategy_universe_snapshot(self):
            return {
                "latest_spots": {"NIFTY": {"price": 26000.0, "fresh": True}},
                "option_descriptors": pair,
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    assert len(adapter._select_atm_option_descriptors("NIFTY")) == 2
    adapter._option_quotes["NFO:NFO:nifty-ce"] = {"oi": 100}
    adapter._option_cumulative["NFO:NFO:nifty-ce"] = {"oi": 100}

    assert adapter._select_atm_option_descriptors("BANKNIFTY") == ()
    assert adapter._option_selection == {}
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner._option_pair_selection is None



def test_delayed_old_underlying_option_record_is_rejected_after_token_reuse():
    from threading import RLock
    from types import SimpleNamespace
    from dataclasses import replace
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    old_pair = (_option("reused-ce", 26000, "CE"), _option("reused-pe", 26000, "PE"))
    new_pair = tuple(
        replace(item, underlying="BANKNIFTY", strike=56000.0, expiry="2026-12-31",
                expiry_type="MONTHLY", symbol=f"BANKNIFTY26123156000{item.option_type}")
        for item in old_pair
    )

    class _Runner:
        _lock = RLock()

        def strategy_universe_snapshot(self):
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "latest_spots": {"BANKNIFTY": {"price": 56000.0, "fresh": True}},
                "option_descriptors": new_pair,
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    adapter._option_keys = tuple(item.key.value for item in new_pair)
    adapter._option_selection = {
        "BANKNIFTY": {
            "underlying": "BANKNIFTY", "strike": 56000.0,
            "expiry": "2026-12-31", "expiry_type": "MONTHLY",
            "ce_key": new_pair[0].key.value, "pe_key": new_pair[1].key.value,
        }
    }

    def record(descriptor):
        return SimpleNamespace(
            instrument=descriptor.key,
            underlying=descriptor.underlying,
            strike=descriptor.strike,
            expiry=descriptor.expiry,
            expiry_type=descriptor.expiry_type,
            option_type=descriptor.option_type,
        )

    # This record was queued under the previous NIFTY contract identity. The
    # broker reuses the same token strings for BANKNIFTY, but its immutable
    # record metadata must not be admitted into the newly selected pair.
    with adapter._current_option_universe_guard(record(old_pair[0])) as accepted:
        assert accepted is False

    # A record produced for the currently active BANKNIFTY descriptor remains
    # admissible, proving the fence is identity-based rather than token-only.
    with adapter._current_option_universe_guard(record(new_pair[0])) as accepted:
        assert accepted is True



def test_delayed_old_option_record_cannot_clear_new_underlying_pair_state(monkeypatch):
    from threading import RLock
    from types import SimpleNamespace
    from dataclasses import replace
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    old_pair = (_option("reused-ce", 26000, "CE"), _option("reused-pe", 26000, "PE"))
    new_pair = tuple(
        replace(item, underlying="BANKNIFTY", strike=56000.0, expiry="2026-12-31",
                expiry_type="MONTHLY", symbol=f"BANKNIFTY26123156000{item.option_type}")
        for item in old_pair
    )

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        _lock = RLock()
        state = _State()

        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": 5}

        def strategy_universe_snapshot(self):
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "latest_spots": {"BANKNIFTY": {"price": 56000.0, "fresh": True}},
                "option_descriptors": new_pair,
            }

    class _LocalFeed:
        def snapshot(self):
            return {}

    adapter = EarlyImpulseSharedRunnerAdapter(_Runner(), _LocalFeed())
    adapter._epoch = 5
    adapter._option_keys = tuple(item.key.value for item in new_pair)
    selection = {
        "underlying": "BANKNIFTY", "strike": 56000.0,
        "expiry": "2026-12-31", "expiry_type": "MONTHLY",
        "ce_key": new_pair[0].key.value, "pe_key": new_pair[1].key.value,
    }
    adapter._option_selection = {"BANKNIFTY": selection}
    adapter.signal_runner.set_option_pair_selection(selection)
    retained_quote = {"key": new_pair[0].key.value, "underlying": "BANKNIFTY", "oi": 800}
    retained_cumulative = {"oi": 800, "volume": 1200}
    adapter._option_quotes[new_pair[0].key.value] = retained_quote
    adapter._option_cumulative[new_pair[0].key.value] = retained_cumulative
    monkeypatch.setattr(adapter, "_record_latency", lambda *_args, **_kwargs: True)

    # Same reused token, but the delayed record carries the old NIFTY identity.
    stale_record = SimpleNamespace(
        instrument=old_pair[0].key,
        underlying="NIFTY", strike=26000.0, expiry=old_pair[0].expiry,
        expiry_type=old_pair[0].expiry_type, option_type="CE",
        received_at_monotonic_ns=1, exchange_timestamp_ns=1,
    )
    adapter._process_record(stale_record, callback_started_ns=2, generation=0)

    assert adapter._option_selection == {"BANKNIFTY": selection}
    assert adapter._option_quotes[new_pair[0].key.value] is retained_quote
    assert adapter._option_cumulative[new_pair[0].key.value] is retained_cumulative
    assert adapter.signal_runner._option_pair_selection == selection
    assert adapter.snapshot()["last_error"] == "STALE_OPTION_RECORD_REJECTED; current pair retained"



def test_queued_old_option_tick_waits_for_rotation_then_cannot_mutate_new_pair(monkeypatch):
    from threading import Event, RLock, Thread
    from time import monotonic_ns, time_ns
    from types import SimpleNamespace
    from app.market_data.contracts import InstrumentKey
    from app.market_data.registry import InstrumentDescriptor
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    def option(expiry, side):
        return InstrumentDescriptor(
            key=InstrumentKey("NFO", "NFO", "reuse-ce" if side == "CE" else "reuse-pe"),
            symbol=f"NIFTY-{expiry}-{side}", instrument_type="option",
            exchange="NFO", segment="NFO", underlying="NIFTY",
            strike=26000.0, option_type=side, expiry=expiry, expiry_type="WEEKLY",
        )

    old_pair = (option("2026-12-03", "CE"), option("2026-12-03", "PE"))
    new_pair = (option("2026-12-10", "CE"), option("2026-12-10", "PE"))

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        def __init__(self):
            self._lock = RLock()
            self._generation_lock = RLock()
            self._run_generation = 63
            self.options = old_pair
            self.state = _State()

        def readiness_snapshot(self):
            return {"enabled": True, "run_generation": self._run_generation}

        def strategy_universe_snapshot(self):
            with self._lock:
                return {
                    "enabled": True, "initial_option_bootstrap_done": True,
                    "run_generation": self._run_generation,
                    "option_descriptors": self.options,
                    "latest_spots": {"NIFTY": {"price": 26000.0, "fresh": False}},
                }

    class _LocalFeed:
        def snapshot(self):
            return {}

    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, _LocalFeed())
    adapter._epoch = 63
    adapter._option_keys = tuple(item.key.value for item in new_pair)
    selection = {
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-10", "expiry_type": "WEEKLY",
        "ce_key": new_pair[0].key.value, "pe_key": new_pair[1].key.value,
    }
    adapter._option_selection = {"NIFTY": selection}
    adapter.signal_runner.set_option_underlying("NIFTY")
    adapter.signal_runner.set_option_pair_selection(selection)
    retained_quote = {
        "key": new_pair[0].key.value, "underlying": "NIFTY",
        "expiry": "2026-12-10", "oi": 900,
    }
    retained_baseline = {"volume": 1200, "oi": 900}
    adapter._option_quotes[new_pair[0].key.value] = retained_quote
    adapter._option_cumulative[new_pair[0].key.value] = retained_baseline
    monkeypatch.setattr(adapter, "_record_latency", lambda *_args, **_kwargs: True)

    rotation_holds_lock = Event()
    allow_rotation = Event()
    tick_finished = Event()
    now_mono, now_wall = monotonic_ns(), time_ns()
    queued_old_tick = SimpleNamespace(
        instrument=old_pair[0].key, underlying="NIFTY", strike=26000.0,
        expiry="2026-12-03", expiry_type="WEEKLY", option_type="CE",
        received_at_monotonic_ns=now_mono, exchange_timestamp_ns=now_wall,
        volume=2000, oi=850, symbol=old_pair[0].symbol, ltp=100.0,
        bid=99.5, ask=100.5, bid_qty=10, ask_qty=10,
    )

    def rotate():
        with runner._lock:
            rotation_holds_lock.set()
            assert allow_rotation.wait(timeout=2.0)
            runner.options = new_pair

    def deliver_queued_tick():
        adapter._process_record(queued_old_tick, callback_started_ns=now_mono + 1, generation=0)
        tick_finished.set()

    rotation_thread = Thread(target=rotate, daemon=True)
    rotation_thread.start()
    assert rotation_holds_lock.wait(timeout=1.0)
    tick_thread = Thread(target=deliver_queued_tick, daemon=True)
    tick_thread.start()
    allow_rotation.set()

    assert tick_finished.wait(timeout=1.0)
    rotation_thread.join(timeout=1.0)
    tick_thread.join(timeout=1.0)
    assert not rotation_thread.is_alive()
    assert not tick_thread.is_alive()
    assert runner._run_generation == 63
    assert adapter._option_selection == {"NIFTY": selection}
    assert adapter._option_quotes[new_pair[0].key.value] is retained_quote
    assert adapter._option_cumulative[new_pair[0].key.value] is retained_baseline
    assert adapter.snapshot()["last_error"] == "STALE_OPTION_RECORD_REJECTED; current pair retained"


def test_option_pair_rotation_retires_previous_evaluation_without_clearing_market_history():
    from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 11, feed_ready=True, connected=True)
    runner.enable()
    market_frame = {
        key: TimedQuote(key, 10_000_000_000, 100.0)
        for key in runner._roles
    }
    runner._aligned_history.append(market_frame)
    runner._last_alignment_signature = tuple(
        (key, 10_000_000_000) for key in runner._roles
    )
    runner._last_result = {
        "status": "EVALUATED",
        "underlying": "NIFTY",
        "option_quotes": [{"key": "old-ce"}, {"key": "old-pe"}],
    }
    runner.set_option_underlying("NIFTY")
    old_selection = {
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "old-ce", "pe_key": "old-pe",
    }
    runner.set_option_pair_selection(old_selection)
    runner._option_quotes.update({
        "old-ce": {"key": "old-ce", "ltp": 100.0},
        "old-pe": {"key": "old-pe", "ltp": 100.0},
    })

    new_selection = {
        **old_selection,
        "expiry": "2026-12-10",
        "ce_key": "new-ce",
        "pe_key": "new-pe",
    }
    runner.set_option_pair_selection(new_selection)

    snapshot = runner.snapshot()
    assert runner._option_pair_selection == new_selection
    assert runner._option_quotes == {}
    assert snapshot["last_result"] is None
    assert snapshot["aligned_history_size"] == 1
    assert runner._last_alignment_signature is not None


def test_reapplying_same_option_pair_does_not_discard_fresh_quotes_or_result():
    runner = EarlyImpulseLiveRunner()
    runner.set_option_underlying("BANKNIFTY")
    selection = {
        "underlying": "BANKNIFTY", "strike": 59000.0,
        "expiry": "2026-11-26", "expiry_type": "MONTHLY",
        "ce_key": "bank-ce", "pe_key": "bank-pe",
    }
    runner.set_option_pair_selection(selection)
    cached = {"key": "bank-ce", "ltp": 123.0}
    result = {"status": "EVALUATED", "underlying": "BANKNIFTY"}
    runner._option_quotes["bank-ce"] = cached
    runner._last_result = result

    runner.set_option_pair_selection(dict(selection))

    assert runner._option_quotes["bank-ce"] is cached
    assert runner._last_result is result


def test_option_underlying_rotation_retires_previous_evaluation_context():
    runner = EarlyImpulseLiveRunner()
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "nifty-ce", "pe_key": "nifty-pe",
    })
    runner._option_quotes["nifty-ce"] = {"key": "nifty-ce"}
    runner._last_result = {"status": "EVALUATED", "underlying": "NIFTY"}

    runner.set_option_underlying("BANKNIFTY")

    assert runner._option_pair_selection is None
    assert runner._option_quotes == {}
    assert runner._last_result is None


def test_published_signal_keeps_exact_option_pair_identity_for_history_audit(monkeypatch):
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner import early_impulse_signal_runner as runner_module

    runner = EarlyImpulseLiveRunner()
    roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }
    runner.configure_roles(roles)
    runner.on_session("LIVE", 17, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    selection = {
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": "NFO:NFO:7001", "pe_key": "NFO:NFO:7002",
    }
    runner.set_option_pair_selection(selection)

    monkeypatch.setattr(
        runner_module, "build_synchronized_snapshot",
        lambda history, now_ns, **kwargs: {
            "aligned": True,
            "quotes": {
                key: {"timestamp_ns": now_ns, "price": 100.0}
                for key in roles
            },
            "observed_skew_ns": 0,
        },
    )
    monkeypatch.setattr(
        runner_module, "evaluate_market_features",
        lambda _features: {
            "eligible": True, "direction": "BUY", "score": 86,
            "entry": 100.0, "invalidation": 99.0,
        },
    )

    result = None
    for index, (identity, role) in enumerate(roles.items(), start=1):
        exchange, segment, token = identity.split(":")
        received_ns = index * 1_000_000_000
        record = MarketDataRecord(
            instrument=InstrumentKey(exchange, segment, token),
            symbol=role.upper(), instrument_type=(
                InstrumentType.INDEX if role != "future" else InstrumentType.FUTURE
            ),
            timestamp_ns=received_ns, exchange_timestamp_ns=received_ns,
            received_at_monotonic_ns=received_ns,
            ltp=100.0, close=100.0, bid=99.9, ask=100.1,
            bid_qty=10, ask_qty=10, volume=index * 100,
        )
        result = runner.on_tick(record, 17, True, received_ns)

    assert result is not None
    assert result["option_pair_selection"] == selection
    assert result["option_pair_evaluation_usable"] is False
    published = runner.store.snapshot(now=3.0)["signals"]
    assert len(published) == 1
    assert published[0]["option_pair_selection"] == selection
    assert published[0]["feed_epoch"] == 17


def test_consumer_generation_rotation_clears_previous_market_and_option_context():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()
    runner.set_consumer_generation(4)
    runner._history["NSE:NSE:26000"] = []
    runner._last_result = {"status": "OLD_CONSUMER"}
    runner._option_quotes["old-ce"] = {"consumer_generation": 4}

    runner.set_consumer_generation(5)

    assert runner._consumer_generation == 5
    assert runner._history == {}
    assert not runner._aligned_history
    assert runner._last_result is None
    assert runner._option_quotes == {}


def test_option_quote_from_retired_consumer_generation_is_rejected():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.set_option_underlying("NIFTY")
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "ce-key", "pe_key": "pe-key",
    })
    runner.set_consumer_generation(5)
    runner.enable()

    runner.on_option_quote({
        "key": "ce-key", "underlying": "NIFTY", "option_type": "CE",
        "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "feed_epoch": 7, "consumer_generation": 4,
    }, 7)

    assert "ce-key" not in runner._option_quotes
    assert runner._option_invalidation_reasons["ce-key"] == (
        "CONSUMER_GENERATION_PROVENANCE_MISMATCH"
    )


def test_core_tick_with_wrong_consumer_generation_cannot_mutate_history():
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    runner = EarlyImpulseLiveRunner()
    identity = "NSE:NSE:26000"
    runner.configure_roles({
        identity: "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.set_consumer_generation(9)
    runner.enable()
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_000_000_000, ltp=100.0, close=100.0,
        bid=99.9, ask=100.0, bid_qty=10, ask_qty=10, volume=100,
    )

    result = runner.on_tick(
        record, 7, True, 1_000_000_000, consumer_generation=8
    )

    assert result is None
    assert runner._history == {}
    assert runner._last_received_ns == {}


def test_core_tick_without_generation_is_rejected_after_live_generation_is_set():
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    runner = EarlyImpulseLiveRunner()
    identity = "NSE:NSE:26000"
    runner.configure_roles({
        identity: "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.set_consumer_generation(9)
    runner.enable()
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_000_000_000, ltp=100.0, close=100.0,
    )

    result = runner.on_tick(record, 7, True, 1_000_000_000)

    assert result is None
    assert runner._history == {}
    assert runner._last_received_ns == {}


def test_feed_epoch_and_consumer_restart_retire_old_option_context_together():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 20, feed_ready=True, connected=True)
    runner.set_option_underlying("NIFTY")
    old_pair = {
        "underlying": "NIFTY", "strike": 26000.0, "expiry": "2026-12-03",
        "expiry_type": "WEEKLY", "ce_key": "old-ce", "pe_key": "old-pe",
    }
    runner.set_option_pair_selection(old_pair)
    runner.set_consumer_generation(11)
    runner.enable()
    runner._option_quotes["old-ce"] = {
        "key": "old-ce", "consumer_generation": 11, "feed_epoch": 20,
    }
    runner._history["NSE:NSE:26000"] = []

    # Shared Runner epoch recovery clears old feed state; local consumer
    # restart then advances the independent callback generation.
    runner.on_session("LIVE", 21, feed_ready=True, connected=True)
    runner.set_consumer_generation(12)
    new_pair = {
        "underlying": "NIFTY", "strike": 26100.0, "expiry": "2026-12-10",
        "expiry_type": "WEEKLY", "ce_key": "new-ce", "pe_key": "new-pe",
    }
    runner.set_option_pair_selection(new_pair)

    assert runner.snapshot()["feed_epoch"] == 21
    assert runner.snapshot()["consumer_generation"] == 12
    assert runner._history == {}
    assert runner._option_quotes == {}
    assert runner._option_pair_selection == new_pair
    assert runner._last_result is None


def test_inflight_old_callback_cannot_cross_restart_generation_fence():
    from threading import Event, Thread
    from time import monotonic_ns, time_ns

    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
    from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter

    readiness_entered = Event()
    release_readiness = Event()

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _Runner:
        state = _State()

        def __init__(self):
            self.calls = 0

        def readiness_snapshot(self):
            self.calls += 1
            if self.calls == 1:
                readiness_entered.set()
                assert release_readiness.wait(timeout=3)
            return {"enabled": True, "run_generation": 9}

    runner = _Runner()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed=object())
    roles = {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }
    adapter._roles = dict(roles)
    adapter._epoch = 9
    adapter._callback_generation = 4
    adapter.signal_runner.configure_roles(roles)
    adapter.signal_runner.on_session("LIVE", 9, feed_ready=True, connected=True)
    adapter.signal_runner.set_consumer_generation(4)
    adapter.signal_runner.enable()

    now_mono = monotonic_ns()
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=time_ns(), exchange_timestamp_ns=time_ns(),
        received_at_monotonic_ns=now_mono,
        ltp=26000.0, close=25990.0, bid=25999.0, ask=26001.0,
        bid_qty=10, ask_qty=10, volume=100,
    )

    callback = Thread(
        target=lambda: adapter._on_record_for_generation(record, 4),
        daemon=True,
    )
    callback.start()
    assert readiness_entered.wait(timeout=2)

    # A replacement consumer is installed while the old callback is paused
    # before its second readiness/generation fence.
    with adapter._lock:
        adapter._callback_generation = 5
        adapter.signal_runner.set_consumer_generation(5)
    release_readiness.set()
    callback.join(timeout=3)

    assert not callback.is_alive()
    assert runner.calls == 1
    assert adapter.signal_runner._consumer_generation == 5
    assert adapter.signal_runner._history == {}
    assert adapter.signal_runner._last_received_ns == {}
    assert adapter.signal_runner.snapshot()["evaluations"] == 0
    assert adapter.signal_runner.store.snapshot(now=monotonic_ns() / 1e9)["signal_count"] == 0
    assert adapter.snapshot()["latency"]["last_callback_duration_ms"] is None

@pytest.mark.parametrize(
    ("epoch", "feed_ready", "received_ns"),
    [
        (True, True, 1_000_000_000),
        (1.0, True, 1_000_000_000),
        (1, 1, 1_000_000_000),
        (1, True, True),
        (1, True, 1.0),
        (1, True, "1000000000"),
    ],
)
def test_core_tick_rejects_malformed_epoch_readiness_and_receive_clock(
    epoch, feed_ready, received_ns,
):
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord

    runner = EarlyImpulseLiveRunner()
    identity = "NSE:NSE:26000"
    runner.configure_roles({
        identity: "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 1, feed_ready=True, connected=True)
    runner.set_consumer_generation(3)
    runner.enable()
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_000_000_000, ltp=100.0, close=100.0,
        bid=99.9, ask=100.0, bid_qty=10, ask_qty=10, volume=100,
    )

    result = runner.on_tick(
        record, epoch, feed_ready, received_ns, consumer_generation=3,
    )

    assert result is None
    assert runner._history == {}
    assert runner._last_received_ns == {}
    assert runner._evaluations == 0

@pytest.mark.parametrize(
    ("bad_epoch", "bad_generation"),
    [
        (True, 12),
        (77.0, 12),
        (77, True),
        (77, 12.0),
        (77, 0),
        (77, None),
    ],
)
def test_option_quote_rejects_noncanonical_live_provenance_without_evicting_valid_leg(
    bad_epoch, bad_generation,
):
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 77, feed_ready=True, connected=True)
    runner.set_consumer_generation(12)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    ce_key, pe_key = "NFO:NFO:991", "NFO:NFO:992"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": ce_key, "pe_key": pe_key,
    })
    received, exchange = monotonic_ns(), time_ns()

    def make_quote(key, side, feed_epoch, consumer_generation):
        return {
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": received,
            "exchange_timestamp_ns": exchange,
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
            "feed_epoch": feed_epoch, "consumer_generation": consumer_generation,
        }

    runner.on_option_quote(make_quote(ce_key, "CE", 77, 12), 77)
    assert set(runner._option_quotes) == {ce_key}

    runner.on_option_quote(
        make_quote(pe_key, "PE", bad_epoch, bad_generation), 77
    )

    assert set(runner._option_quotes) == {ce_key}
    assert runner._option_quotes[ce_key]["consumer_generation"] == 12
    assert pe_key not in runner._option_quotes


@pytest.mark.parametrize("bad_epoch", [True, 77.0, -1, "77"])
def test_option_quote_rejects_malformed_epoch_argument_without_mutation(bad_epoch):
    from time import monotonic_ns, time_ns

    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 77, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    key = "NFO:NFO:993"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": key, "pe_key": "NFO:NFO:994",
    })
    quote = {
        "key": key, "underlying": "NIFTY", "option_type": "CE",
        "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "received_at_monotonic_ns": monotonic_ns(),
        "exchange_timestamp_ns": time_ns(),
        "ltp": 100.0, "bid": 99.5, "ask": 100.5,
        "bid_qty": 10, "ask_qty": 10,
    }

    runner.on_option_quote(quote, bad_epoch)

    assert runner._option_quotes == {}
    assert runner.snapshot()["option_quote_count"] == 0

def test_option_pair_refreshes_require_both_legs_to_realign_and_reject_delayed_leg(monkeypatch):
    """A one-leg refresh cannot make an old opposite leg look synchronized."""
    from app.scanner import early_impulse_signal_runner as runner_module

    clock = {"mono": 10_000_000_000, "wall": 1_800_000_000_000_000_000}
    monkeypatch.setattr(runner_module, "monotonic_ns", lambda: clock["mono"])
    monkeypatch.setattr(runner_module, "time_ns", lambda: clock["wall"])

    runner = EarlyImpulseLiveRunner(max_age_seconds=2.0, max_skew_ms=500.0)
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 31, feed_ready=True, connected=True)
    runner.enable()
    runner.set_option_underlying("NIFTY")
    ce_key, pe_key = "NFO:NFO:3101", "NFO:NFO:3102"
    runner.set_option_pair_selection({
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "ce_key": ce_key, "pe_key": pe_key,
    })

    def quote(key, side):
        return {
            "key": key, "underlying": "NIFTY", "option_type": side,
            "strike": 26000.0, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
            "received_at_monotonic_ns": clock["mono"],
            "exchange_timestamp_ns": clock["wall"],
            "ltp": 100.0, "bid": 99.5, "ask": 100.5,
            "bid_qty": 10, "ask_qty": 10,
        }

    runner.on_option_quote(quote(ce_key, "CE"), 31)
    clock["mono"] += 100_000_000
    clock["wall"] += 100_000_000
    runner.on_option_quote(quote(pe_key, "PE"), 31)
    assert runner._option_pair_ready_locked(clock["mono"], clock["wall"]) is True

    # Refresh CE alone beyond the permitted pair skew. PE is still individually
    # valid, but the pair must remain unusable until PE also advances.
    clock["mono"] += 600_000_000
    clock["wall"] += 600_000_000
    runner.on_option_quote(quote(ce_key, "CE"), 31)
    assert runner._option_pair_ready_locked(clock["mono"], clock["wall"]) is False
    cached_pe = runner._option_quotes[pe_key]

    clock["mono"] += 50_000_000
    clock["wall"] += 50_000_000
    runner.on_option_quote(quote(pe_key, "PE"), 31)
    assert runner._option_pair_ready_locked(clock["mono"], clock["wall"]) is True
    accepted_pe = runner._option_quotes[pe_key]
    assert accepted_pe is not cached_pe

    # A delayed PE callback is older on both clocks. It must not replace the
    # accepted PE refresh or break the now-aligned pair.
    delayed = quote(pe_key, "PE")
    delayed["received_at_monotonic_ns"] -= 100_000_000
    delayed["exchange_timestamp_ns"] -= 100_000_000
    clock["mono"] += 50_000_000
    clock["wall"] += 50_000_000
    runner.on_option_quote(delayed, 31)

    assert runner._option_quotes[pe_key] is accepted_pe
    assert runner._option_invalidation_reasons[pe_key] == "OUT_OF_ORDER_RECEIVE_TIMESTAMP"
    assert runner._option_pair_ready_locked(clock["mono"], clock["wall"]) is True
