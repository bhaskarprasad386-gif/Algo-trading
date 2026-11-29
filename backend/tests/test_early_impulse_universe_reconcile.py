"""Early Impulse reconciliation must detect contract identity changes."""
from threading import RLock
from types import SimpleNamespace

from app.market_data.contracts import InstrumentKey
from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter


class _LocalFeed:
    def snapshot(self):
        return {"consumer_count": 1, "subscription_count": 5}


class _Feed:
    def __init__(self):
        self.stopped = False

    def stop(self):
        self.stopped = True


class _Runner:
    def __init__(self, universe):
        self._generation_lock = RLock()
        self._run_generation = universe["run_generation"]
        self._universe = universe

    def strategy_universe_snapshot(self):
        with self._generation_lock:
            return self._universe


def _descriptor(token, *, underlying, kind, exchange, strike=None,
                side=None, expiry=None, expiry_type=None):
    key = InstrumentKey(exchange, exchange, token)
    return SimpleNamespace(
        key=key,
        underlying=underlying,
        instrument_type=kind,
        exchange=exchange,
        segment=exchange,
        strike=strike,
        option_type=side,
        expiry=expiry,
        expiry_type=expiry_type,
    )


def _universe(option_expiry="2026-12-03", *, generation=9, spot_fresh=True):
    spot = _descriptor("NIFTY", underlying="NIFTY", kind="index", exchange="NSE")
    future = _descriptor("NIFTY-FUT", underlying="NIFTY", kind="future", exchange="NFO")
    cross = _descriptor("BANKNIFTY", underlying="BANKNIFTY", kind="index", exchange="NSE")
    ce = _descriptor(
        "NIFTY-ATM-CE", underlying="NIFTY", kind="option", exchange="NFO",
        strike=24000.0, side="CE", expiry=option_expiry, expiry_type="WEEKLY",
    )
    pe = _descriptor(
        "NIFTY-ATM-PE", underlying="NIFTY", kind="option", exchange="NFO",
        strike=24000.0, side="PE", expiry=option_expiry, expiry_type="WEEKLY",
    )
    active = {item.key.value: item for item in (spot, future, cross, ce, pe)}
    return {
        "enabled": True,
        "initial_option_bootstrap_done": True,
        "run_generation": generation,
        "active_descriptors": active,
        "option_descriptors": (ce, pe),
        "latest_spots": {
            "NIFTY": {"price": 24010.0, "fresh": spot_fresh},
        },
    }


def _configured_adapter(universe):
    runner = _Runner(universe)
    adapter = EarlyImpulseSharedRunnerAdapter(runner, _LocalFeed())
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = universe["run_generation"]
    adapter._option_keys = ("NFO:NFO:NIFTY-ATM-CE", "NFO:NFO:NIFTY-ATM-PE")
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY",
            "strike": 24000.0,
            "expiry": "2026-11-26",
            "expiry_type": "WEEKLY",
            "ce_key": adapter._option_keys[0],
            "pe_key": adapter._option_keys[1],
        }
    }
    adapter.feed = _Feed()
    return adapter, runner


def test_reconcile_detects_expiry_identity_change_when_broker_reuses_tokens():
    universe = _universe(option_expiry="2026-12-03")
    adapter, runner = _configured_adapter(universe)
    old_feed = adapter.feed
    starts = []

    original_option_keys = adapter._option_keys

    def restart():
        starts.append(True)
        adapter.feed = _Feed()
        adapter._epoch = runner._run_generation
        adapter._option_selection = {
            "NIFTY": {
                "underlying": "NIFTY",
                "strike": 24000.0,
                "expiry": "2026-12-03",
                "expiry_type": "WEEKLY",
                "ce_key": original_option_keys[0],
                "pe_key": original_option_keys[1],
            }
        }
        return {"status": "RUNNING"}

    adapter._start = restart

    result = adapter.reconcile_active_universe()

    assert result == {"status": "RUNNING"}
    assert starts == [True]
    assert old_feed.stopped is True
    assert adapter.feed is not old_feed
    assert adapter._option_selection["NIFTY"]["expiry"] == "2026-12-03"
    assert adapter._last_error is None


def test_reconcile_does_not_churn_same_contracts_when_spot_is_temporarily_stale():
    universe = _universe(option_expiry="2026-11-26", spot_fresh=False)
    adapter, _runner = _configured_adapter(universe)
    old_feed = adapter.feed
    starts = []
    adapter._start = lambda: starts.append(True)

    result = adapter.reconcile_active_universe()

    assert result["status"] == "RUNNING"
    assert starts == []
    assert adapter.feed is old_feed
    assert old_feed.stopped is False


def test_reconcile_restarts_after_shared_runner_epoch_changes_without_contract_rotation():
    universe = _universe(option_expiry="2026-11-26", generation=10)
    adapter, runner = _configured_adapter(universe)
    adapter._epoch = 9
    old_feed = adapter.feed
    starts = []

    def restart():
        starts.append(True)
        adapter.feed = _Feed()
        adapter._epoch = runner._run_generation
        return {"status": "RUNNING"}

    adapter._start = restart

    result = adapter.reconcile_active_universe()

    assert result == {"status": "RUNNING"}
    assert starts == [True]
    assert old_feed.stopped is True
    assert adapter._epoch == 10


def test_failed_universe_rebind_stays_stopped_and_reports_reason():
    universe = _universe(option_expiry="2026-12-03")
    adapter, _runner = _configured_adapter(universe)
    old_feed = adapter.feed

    def fail_restart():
        raise RuntimeError("Shared Runner contracts not ready")

    adapter._start = fail_restart

    try:
        adapter.reconcile_active_universe()
    except RuntimeError as exc:
        assert "Shared Runner contracts not ready" in str(exc)
    else:
        raise AssertionError("reconcile must surface a failed local rebind")

    assert old_feed.stopped is True
    assert adapter.feed is None
    assert adapter._last_error == (
        "UNIVERSE_REBIND_FAILED: Shared Runner contracts not ready"
    )
    assert adapter.snapshot()["status"] == "STOPPED"


def test_atm_pair_rotation_with_reused_tokens_clears_quote_and_cumulative_caches():
    universe = _universe(option_expiry="2026-12-03")
    adapter, _runner = _configured_adapter(universe)
    ce_key, pe_key = adapter._option_keys

    # Simulate old-expiry data keyed by broker tokens that are reused by the
    # newly selected expiry. A token-only cache would incorrectly carry these
    # volume/OI baselines into the replacement contracts.
    adapter._option_quotes = {
        ce_key: {"key": ce_key, "expiry": "2026-11-26", "volume": 1500, "oi": 9000},
        pe_key: {"key": pe_key, "expiry": "2026-11-26", "volume": 1300, "oi": 8000},
    }
    adapter._option_cumulative = {
        ce_key: {"volume": 1500, "oi": 9000},
        pe_key: {"volume": 1300, "oi": 8000},
    }

    selected = adapter._select_atm_option_descriptors("NIFTY", snapshot=universe)

    assert len(selected) == 2
    assert adapter._option_selection["NIFTY"]["expiry"] == "2026-12-03"
    assert adapter._option_selection["NIFTY"]["ce_key"] == ce_key
    assert adapter._option_selection["NIFTY"]["pe_key"] == pe_key
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner.snapshot()["option_pair_state"] == "WAITING_FOR_BOTH_LEGS"


def test_unchanged_atm_pair_keeps_valid_cumulative_baselines():
    universe = _universe(option_expiry="2026-11-26")
    adapter, _runner = _configured_adapter(universe)
    ce_key, pe_key = adapter._option_keys
    adapter._option_quotes = {
        ce_key: {"key": ce_key, "volume": 120, "oi": 450},
        pe_key: {"key": pe_key, "volume": 110, "oi": 430},
    }
    adapter._option_cumulative = {
        ce_key: {"volume": 120, "oi": 450},
        pe_key: {"volume": 110, "oi": 430},
    }

    selected = adapter._select_atm_option_descriptors("NIFTY", snapshot=universe)

    assert len(selected) == 2
    assert adapter._option_quotes[ce_key]["volume"] == 120
    assert adapter._option_cumulative[ce_key] == {"volume": 120, "oi": 450}


def test_atm_selection_isolated_to_configured_underlying_when_both_chains_are_present():
    universe = _universe(option_expiry="2026-12-03")
    bank_ce = _descriptor(
        "BANK-ATM-CE", underlying="BANKNIFTY", kind="option", exchange="NFO",
        strike=56000.0, side="CE", expiry="2026-12-31", expiry_type="MONTHLY",
    )
    bank_pe = _descriptor(
        "BANK-ATM-PE", underlying="BANKNIFTY", kind="option", exchange="NFO",
        strike=56000.0, side="PE", expiry="2026-12-31", expiry_type="MONTHLY",
    )
    universe["option_descriptors"] = (
        *universe["option_descriptors"], bank_ce, bank_pe,
    )
    universe["latest_spots"]["BANKNIFTY"] = {"price": 56020.0, "fresh": True}
    adapter, _runner = _configured_adapter(universe)

    selected = adapter._select_atm_option_descriptors("NIFTY", snapshot=universe)

    assert len(selected) == 2
    assert {item.underlying for item in selected} == {"NIFTY"}
    assert adapter._option_selection["NIFTY"]["expiry_type"] == "WEEKLY"
    assert adapter._option_selection["NIFTY"]["ce_key"] == "NFO:NFO:NIFTY-ATM-CE"


def test_stale_spot_retires_pair_and_all_token_keyed_option_state():
    universe = _universe(option_expiry="2026-11-26", spot_fresh=False)
    adapter, _runner = _configured_adapter(universe)
    ce_key, pe_key = adapter._option_keys
    adapter._option_quotes = {ce_key: {"volume": 100}, pe_key: {"volume": 200}}
    adapter._option_cumulative = {
        ce_key: {"volume": 100, "oi": 500},
        pe_key: {"volume": 200, "oi": 600},
    }

    selected = adapter._select_atm_option_descriptors("NIFTY", snapshot=universe)

    assert selected == ()
    assert adapter._option_selection == {}
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner.snapshot()["option_pair_state"] == "NOT_SELECTED"


def test_partial_option_tick_preserves_last_valid_independent_counter_baseline():
    adapter, _runner = _configured_adapter(_universe())
    key = adapter._option_keys[0]
    adapter._option_cumulative[key] = {"volume": 1000, "oi": 5000}

    volume_delta, oi_delta = adapter._option_cumulative_deltas(key, None, 5100)

    assert volume_delta is None
    assert oi_delta == 100
    assert adapter._option_cumulative[key] == {"volume": 1000, "oi": 5100}

    volume_delta, oi_delta = adapter._option_cumulative_deltas(key, 1125, None)

    assert volume_delta == 125
    assert oi_delta is None
    assert adapter._option_cumulative[key] == {"volume": 1125, "oi": 5100}


def test_volume_counter_reset_suppresses_delta_but_oi_decrease_remains_valid():
    adapter, _runner = _configured_adapter(_universe())
    key = adapter._option_keys[0]
    adapter._option_cumulative[key] = {"volume": 9000, "oi": 12000}

    volume_delta, oi_delta = adapter._option_cumulative_deltas(key, 25, 40)

    assert volume_delta is None
    # OI is an outstanding-position snapshot; a decrease is real unwinding,
    # not a cumulative counter reset.
    assert oi_delta == -11960
    assert adapter._option_cumulative[key] == {"volume": 25, "oi": 40}

    volume_delta, oi_delta = adapter._option_cumulative_deltas(key, 75, 65)

    assert volume_delta == 50
    assert oi_delta == 25
    assert adapter._option_cumulative[key] == {"volume": 75, "oi": 65}


def test_cumulative_counter_reset_for_new_option_contract_does_not_reuse_old_token_baseline():
    universe = _universe(option_expiry="2026-12-03")
    adapter, _runner = _configured_adapter(universe)
    ce_key = adapter._option_keys[0]
    adapter._option_cumulative[ce_key] = {"volume": 99000, "oi": 45000}

    adapter._select_atm_option_descriptors("NIFTY", snapshot=universe)

    assert ce_key not in adapter._option_cumulative
    volume_delta, oi_delta = adapter._option_cumulative_deltas(ce_key, 15, 20)
    assert volume_delta is None
    assert oi_delta is None


def test_open_interest_decrease_emits_negative_unwinding_delta():
    adapter, _runner = _configured_adapter(_universe())
    key = adapter._option_keys[0]
    adapter._option_cumulative[key] = {"volume": 300, "oi": 18000}

    volume_delta, oi_delta = adapter._option_cumulative_deltas(key, 350, 17400)

    assert volume_delta == 50
    assert oi_delta == -600
    assert adapter._option_cumulative[key] == {"volume": 350, "oi": 17400}



def test_epoch_reconcile_rebinds_new_generation_and_rejects_retired_feed_callback(monkeypatch):
    from time import monotonic_ns, time_ns

    from app.market_data.contracts import InstrumentType, MarketDataRecord
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module

    class _State:
        def is_instrument_allowed(self, _key):
            return True

    class _LiveRunner(_Runner):
        def __init__(self, universe):
            super().__init__(universe)
            self._lock = RLock()
            self.state = _State()
            self.readiness_calls = 0

        def readiness_snapshot(self):
            with self._generation_lock:
                self.readiness_calls += 1
                return {
                    "enabled": True,
                    "run_generation": self._run_generation,
                }

    class _LocalFeed:
        def __init__(self):
            self.callbacks = []
            self.cleared = []

        def register_normalized_callback(self, consumer, callback, **_kwargs):
            self.callbacks.append((consumer, callback))

        def clear_consumer(self, consumer):
            self.cleared.append(consumer)

        def snapshot(self):
            return {"consumer_count": 1, "subscription_count": 5}

    class _StartedFeed:
        def __init__(self, _consumer, manager, warm_start=False):
            self.manager = manager
            self.started = False
            self.stopped = False

        def start(self, _descriptors, callback):
            self.manager.register_normalized_callback("early-impulse-pro:shared-runner", callback)
            self.callback = callback
            self.started = True

        def stop(self):
            self.stopped = True
            self.started = False
            self.manager.clear_consumer("early-impulse-pro:shared-runner")

    universe = _universe(option_expiry="2026-11-26", generation=11)
    runner = _LiveRunner(universe)
    local_feed = _LocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 11
    adapter._option_keys = ("NFO:NFO:NIFTY-ATM-CE", "NFO:NFO:NIFTY-ATM-PE")
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 24000.0,
            "expiry": "2026-11-26", "expiry_type": "WEEKLY",
            "ce_key": adapter._option_keys[0], "pe_key": adapter._option_keys[1],
        }
    }
    old_feed = _StartedFeed("early-impulse-pro:shared-runner", local_feed)
    adapter.feed = old_feed
    adapter.signal_runner.configure_roles(adapter._roles)
    adapter.signal_runner.on_session("LIVE", 11, feed_ready=True, connected=True)
    adapter._callback_generation = 1
    adapter.signal_runner.set_consumer_generation(adapter._callback_generation)
    adapter.signal_runner.enable()
    old_generation = adapter._callback_generation
    old_callback = lambda record: adapter._on_record_for_generation(record, old_generation)

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _StartedFeed)

    # Advance the Shared Runner epoch while keeping the same role/option
    # identities. Reconciliation must still retire and rebind the local feed.
    with runner._generation_lock:
        runner._run_generation = 12
        runner._universe = _universe(
            option_expiry="2026-11-26", generation=12
        )

    result = adapter.reconcile_active_universe()

    assert result["status"] == "RUNNING"
    assert old_feed.stopped is True
    assert adapter.feed is not old_feed
    assert adapter._epoch == 12
    assert adapter._callback_generation == old_generation + 2
    assert adapter.signal_runner._consumer_generation == adapter._callback_generation
    assert adapter.signal_runner.snapshot()["feed_epoch"] == 12
    assert len(local_feed.callbacks) == 1
    new_callback = local_feed.callbacks[0][1]

    accepted = []
    monkeypatch.setattr(adapter, "_record_latency", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(
        adapter.signal_runner, "on_tick",
        lambda record, epoch, ready, received, consumer_generation=None: accepted.append(
            (record, epoch, consumer_generation)
        ),
    )
    now_mono = monotonic_ns()
    now_wall = time_ns()
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "NIFTY"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=now_wall, exchange_timestamp_ns=now_wall,
        received_at_monotonic_ns=now_mono,
        ltp=24010.0, close=24000.0, bid=24009.0, ask=24011.0,
        bid_qty=10, ask_qty=10, volume=100,
    )

    calls_before_stale = runner.readiness_calls
    old_callback(record)
    assert runner.readiness_calls == calls_before_stale
    assert accepted == []

    new_callback(record)
    assert len(accepted) == 1
    assert accepted[0][0] is record
    assert accepted[0][1] == 12
    assert accepted[0][2] == adapter._callback_generation



def test_operator_off_during_epoch_reconcile_fences_inflight_old_callback_and_prevents_rebind(monkeypatch):
    from threading import Event, Thread

    from app.scanner import early_impulse_shared_runner_adapter as adapter_module

    readiness_entered = Event()
    release_readiness = Event()
    callback_finished = Event()
    stop_entered = Event()
    feed_factory_calls = []

    class _ConcurrentRunner(_Runner):
        def readiness_snapshot(self):
            readiness_entered.set()
            assert release_readiness.wait(timeout=3)
            return {"enabled": True, "run_generation": self._run_generation}

    class _CallbackBarrierFeed:
        def __init__(self):
            self.stopped = False

        def stop(self):
            self.stopped = True
            stop_entered.set()
            assert callback_finished.wait(timeout=3)

    universe = _universe(option_expiry="2026-11-26", generation=11)
    runner = _ConcurrentRunner(universe)
    adapter = EarlyImpulseSharedRunnerAdapter(runner, _LocalFeed())
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 11
    adapter._callback_generation = 7
    adapter.signal_runner.configure_roles(adapter._roles)
    adapter.signal_runner.on_session("LIVE", 11, feed_ready=True, connected=True)
    adapter._callback_generation = 1
    adapter.signal_runner.set_consumer_generation(7)
    adapter.signal_runner.enable()
    old_feed = _CallbackBarrierFeed()
    adapter.feed = old_feed

    def replacement_feed(*_args, **_kwargs):
        feed_factory_calls.append(True)
        raise AssertionError("OFF-fenced reconciliation must not create a replacement feed")

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", replacement_feed)

    # The old callback has entered, but is paused before its adapter-generation
    # commit check. Reconciliation must advance the generation before waiting
    # for the old feed's callback barrier.
    callback_thread = Thread(
        target=lambda: (
            adapter._on_record_for_generation(object(), 7),
            callback_finished.set(),
        ),
        daemon=True,
    )
    callback_thread.start()
    assert readiness_entered.wait(timeout=2)

    with runner._generation_lock:
        runner._run_generation = 12
        runner._universe = _universe(
            option_expiry="2026-11-26", generation=12
        )

    reconcile_errors = []

    def reconcile():
        try:
            adapter.reconcile_active_universe()
        except Exception as exc:
            reconcile_errors.append(exc)

    reconcile_thread = Thread(target=reconcile, daemon=True)
    reconcile_thread.start()
    assert stop_entered.wait(timeout=2)

    # OFF intent is published independently of the lifecycle lock, while
    # reconciliation is still waiting for the in-flight callback to drain.
    stop_thread = Thread(target=adapter.stop, daemon=True)
    stop_thread.start()
    assert adapter._off_requested.wait(timeout=2)

    release_readiness.set()
    callback_thread.join(timeout=3)
    reconcile_thread.join(timeout=3)
    stop_thread.join(timeout=3)

    assert not callback_thread.is_alive()
    assert not reconcile_thread.is_alive()
    assert not stop_thread.is_alive()
    assert old_feed.stopped is True
    assert len(reconcile_errors) == 1
    assert "OFF intent fences feed start" in str(reconcile_errors[0])
    assert feed_factory_calls == []
    assert adapter.feed is None
    assert adapter._desired_enabled is False
    assert adapter._off_requested.is_set()
    assert adapter.signal_runner.snapshot()["enabled"] is False
    assert adapter.signal_runner._history == {}
    assert adapter.signal_runner._last_received_ns == {}
    assert adapter.snapshot()["latency"]["last_callback_duration_ms"] is None



def test_concurrent_epoch_reconcile_registers_only_one_local_feed(monkeypatch):
    from threading import Event, Thread

    from app.scanner import early_impulse_shared_runner_adapter as adapter_module

    feed_start_entered = Event()
    release_feed_start = Event()
    second_reconcile_entered = Event()
    created_feeds = []

    class _LocalFeedWithCallbacks:
        def __init__(self):
            self.callbacks = []
            self.cleared = []

        def register_normalized_callback(self, consumer, callback, **_kwargs):
            self.callbacks.append((consumer, callback))

        def clear_consumer(self, consumer):
            self.cleared.append(consumer)

        def snapshot(self):
            return {"consumer_count": 1, "subscription_count": 5}

    class _NewFeed:
        def __init__(self, _consumer, manager, warm_start=False):
            self.manager = manager
            self.stopped = False
            created_feeds.append(self)

        def start(self, _descriptors, callback):
            self.manager.register_normalized_callback(
                "early-impulse-pro:shared-runner", callback
            )
            feed_start_entered.set()
            assert release_feed_start.wait(timeout=3)

        def stop(self):
            self.stopped = True
            self.manager.clear_consumer("early-impulse-pro:shared-runner")

    universe = _universe(option_expiry="2026-11-26", generation=11)
    runner = _Runner(universe)
    local_feed = _LocalFeedWithCallbacks()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 11
    adapter._option_keys = (
        "NFO:NFO:NIFTY-ATM-CE", "NFO:NFO:NIFTY-ATM-PE"
    )
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 24000.0,
            "expiry": "2026-11-26", "expiry_type": "WEEKLY",
            "ce_key": adapter._option_keys[0], "pe_key": adapter._option_keys[1],
        }
    }
    old_feed = _Feed()
    adapter.feed = old_feed
    adapter.signal_runner.configure_roles(adapter._roles)
    adapter.signal_runner.on_session("LIVE", 11, feed_ready=True, connected=True)
    adapter._callback_generation = 1
    adapter.signal_runner.set_consumer_generation(adapter._callback_generation)
    adapter.signal_runner.enable()

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _NewFeed)
    with runner._generation_lock:
        runner._run_generation = 12
        runner._universe = _universe(
            option_expiry="2026-11-26", generation=12
        )

    results = []
    errors = []

    def reconcile(first=False):
        if not first:
            second_reconcile_entered.set()
        try:
            results.append(adapter.reconcile_active_universe())
        except Exception as exc:
            errors.append(exc)

    first_thread = Thread(target=lambda: reconcile(first=True), daemon=True)
    second_thread = Thread(target=reconcile, daemon=True)
    first_thread.start()
    assert feed_start_entered.wait(timeout=2)

    # The first reconciliation owns the lifecycle lock while its new feed is
    # registering. A simultaneous supervisor pass must wait, then observe the
    # committed epoch instead of creating a second local consumer.
    second_thread.start()
    assert second_reconcile_entered.wait(timeout=2)
    release_feed_start.set()

    first_thread.join(timeout=3)
    second_thread.join(timeout=3)

    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    assert errors == []
    assert len(results) == 2
    assert len(created_feeds) == 1
    assert old_feed.stopped is True
    assert adapter.feed is created_feeds[0]
    assert adapter._epoch == 12
    assert adapter._callback_generation == 2
    assert adapter.signal_runner._consumer_generation == 2
    assert len(local_feed.callbacks) == 1
    assert adapter.snapshot()["status"] == "RUNNING"



def test_post_start_epoch_validation_failure_cleans_partial_consumer_before_recovery(monkeypatch):
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module

    class _CallbackLocalFeed:
        def __init__(self):
            self.callbacks = []
            self.clear_calls = 0

        def register_normalized_callback(self, consumer, callback, **_kwargs):
            self.callbacks.append((consumer, callback))

        def clear_consumer(self, consumer):
            self.clear_calls += 1
            self.callbacks = [
                item for item in self.callbacks if item[0] != consumer
            ]

        def snapshot(self):
            return {
                "consumer_count": len({consumer for consumer, _ in self.callbacks}),
                "subscription_count": 5 if self.callbacks else 0,
            }

    universe = _universe(option_expiry="2026-11-26", generation=11)
    runner = _Runner(universe)
    local_feed = _CallbackLocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }
    adapter._epoch = 10
    adapter._option_keys = (
        "NFO:NFO:NIFTY-ATM-CE", "NFO:NFO:NIFTY-ATM-PE"
    )
    adapter._option_selection = {
        "NIFTY": {
            "underlying": "NIFTY", "strike": 24000.0,
            "expiry": "2026-11-26", "expiry_type": "WEEKLY",
            "ce_key": adapter._option_keys[0], "pe_key": adapter._option_keys[1],
        }
    }
    old_feed = _Feed()
    adapter.feed = old_feed
    adapter.signal_runner.configure_roles(adapter._roles)
    adapter.signal_runner.on_session("LIVE", 10, feed_ready=True, connected=True)
    adapter._callback_generation = 1
    adapter.signal_runner.set_consumer_generation(adapter._callback_generation)
    adapter.signal_runner.enable()

    created = []

    class _EpochChangingFeed:
        def __init__(self, _consumer, manager, warm_start=False):
            self.manager = manager
            self._started = False
            self.stopped = False
            created.append(self)

        def start(self, _descriptors, callback):
            self.manager.register_normalized_callback(
                "early-impulse-pro:shared-runner", callback
            )
            self._started = True
            if len(created) == 1:
                # Simulate a Shared Runner generation transition after local
                # callback registration but before _start()'s commit fence.
                with runner._generation_lock:
                    runner._run_generation = 13
                    runner._universe = _universe(
                        option_expiry="2026-11-26", generation=13
                    )

        def stop(self):
            self.stopped = True
            self.manager.clear_consumer("early-impulse-pro:shared-runner")

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _EpochChangingFeed)
    with runner._generation_lock:
        runner._run_generation = 12
        runner._universe = _universe(
            option_expiry="2026-11-26", generation=12
        )

    try:
        adapter.reconcile_active_universe()
    except RuntimeError as exc:
        assert "Shared Runner generation changed during Early Impulse feed start" in str(exc)
    else:
        raise AssertionError("post-registration epoch drift must reject the local feed")

    failed_feed = created[0]
    assert old_feed.stopped is True
    assert failed_feed.stopped is True
    assert local_feed.clear_calls == 2
    assert local_feed.callbacks == []
    assert adapter.feed is None
    assert adapter._epoch is None
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False
    assert adapter.snapshot()["status"] == "STOPPED"
    assert "UNIVERSE_REBIND_FAILED" in adapter._last_error

    # Recovery reads the latest stable epoch and installs exactly one fresh
    # local callback; the failed generation cannot remain registered beside it.
    recovered = adapter.recover(max_attempts=1)

    assert recovered["status"] == "RUNNING"
    assert len(created) == 2
    assert created[1].stopped is False
    assert local_feed.clear_calls == 2
    assert len(local_feed.callbacks) == 1
    assert adapter.feed is created[1]
    assert adapter._epoch == 13
    assert adapter.signal_runner._consumer_generation == adapter._callback_generation
    assert adapter.snapshot()["local_feed"]["consumer_count"] == 1



def test_operator_off_during_recovery_registration_clears_partial_local_consumer(monkeypatch):
    from threading import Event, Thread

    from app.scanner import early_impulse_shared_runner_adapter as adapter_module

    registration_entered = Event()
    release_registration = Event()
    stop_finished = Event()

    class _CallbackLocalFeed:
        def __init__(self):
            self.callbacks = []
            self.clear_calls = 0

        def register_normalized_callback(self, consumer, callback, **_kwargs):
            self.callbacks.append((consumer, callback))

        def clear_consumer(self, consumer):
            self.clear_calls += 1
            self.callbacks = [
                item for item in self.callbacks if item[0] != consumer
            ]

        def snapshot(self):
            return {
                "consumer_count": len({consumer for consumer, _ in self.callbacks}),
                "subscription_count": 5 if self.callbacks else 0,
            }

    universe = _universe(option_expiry="2026-11-26", generation=13)
    runner = _Runner(universe)
    local_feed = _CallbackLocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }

    created = []

    class _BlockingFeed:
        def __init__(self, _consumer, manager, warm_start=False):
            self.manager = manager
            self._started = False
            self.stopped = False
            created.append(self)

        def start(self, _descriptors, callback):
            self.manager.register_normalized_callback(
                "early-impulse-pro:shared-runner", callback
            )
            self._started = True
            registration_entered.set()
            assert release_registration.wait(timeout=3)

        def stop(self):
            self.stopped = True
            self.manager.clear_consumer("early-impulse-pro:shared-runner")

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _BlockingFeed)

    recovery_errors = []
    stop_errors = []

    def recover():
        try:
            adapter.recover(max_attempts=1)
        except Exception as exc:
            recovery_errors.append(exc)

    def stop():
        try:
            adapter.stop()
        except Exception as exc:
            stop_errors.append(exc)
        finally:
            stop_finished.set()

    recovery_thread = Thread(target=recover, daemon=True)
    recovery_thread.start()
    assert registration_entered.wait(timeout=2)

    # stop() publishes OFF before waiting for the adapter state/lifecycle
    # locks. The in-flight feed registration must observe that intent.
    stop_thread = Thread(target=stop, daemon=True)
    stop_thread.start()
    assert adapter._off_requested.wait(timeout=2)
    release_registration.set()

    recovery_thread.join(timeout=3)
    stop_thread.join(timeout=3)

    assert not recovery_thread.is_alive()
    assert not stop_thread.is_alive()
    assert stop_finished.is_set()
    assert len(recovery_errors) == 1
    assert "Early Impulse was disabled; recovery cancelled" in str(recovery_errors[0])
    assert stop_errors == []
    assert len(created) == 1
    assert created[0].stopped is True
    assert local_feed.callbacks == []
    assert local_feed.clear_calls >= 1
    assert adapter.feed is None
    assert adapter._desired_enabled is False
    assert adapter._off_requested.is_set()
    assert adapter._last_error == "RECOVERY_CANCELLED: operator disabled Early Impulse during recovery"
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter._option_cumulative == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False
    assert adapter.snapshot()["status"] == "STOPPED"
    assert adapter.snapshot()["local_feed"]["consumer_count"] == 0



def test_retry_exhaustion_rejects_all_stale_callbacks_and_manual_start_recovers(monkeypatch):
    from app.scanner import early_impulse_shared_runner_adapter as adapter_module

    class _CallbackLocalFeed:
        def __init__(self):
            self.callbacks = []
            self.clear_calls = 0

        def register_normalized_callback(self, consumer, callback, **_kwargs):
            self.callbacks.append((consumer, callback))

        def clear_consumer(self, consumer):
            self.clear_calls += 1
            self.callbacks = [
                item for item in self.callbacks if item[0] != consumer
            ]

        def snapshot(self):
            return {
                "consumer_count": len({consumer for consumer, _ in self.callbacks}),
                "subscription_count": 5 if self.callbacks else 0,
            }

    runner = _Runner(_universe(option_expiry="2026-11-26", generation=13))
    local_feed = _CallbackLocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local_feed)
    adapter._desired_enabled = True
    adapter._roles = {
        "NSE:NSE:NIFTY": "spot",
        "NFO:NFO:NIFTY-FUT": "future",
        "NSE:NSE:BANKNIFTY": "cross",
    }
    adapter._role_specs = {
        "spot": ("NIFTY", "index"),
        "future": ("NIFTY", "future"),
        "cross": ("BANKNIFTY", "index"),
    }

    created = []
    registered_callbacks = []

    class _FailThreeThenStartFeed:
        def __init__(self, _consumer, manager, warm_start=False):
            self.manager = manager
            self._started = False
            self.stopped = False
            self.attempt_number = len(created) + 1
            created.append(self)

        def start(self, _descriptors, callback):
            registered_callbacks.append(callback)
            self.manager.register_normalized_callback(
                "early-impulse-pro:shared-runner", callback
            )
            if self.attempt_number <= 3:
                self._started = True
                raise RuntimeError(f"simulated start failure {self.attempt_number}")
            self._started = True

        def stop(self):
            self.stopped = True
            self.manager.clear_consumer("early-impulse-pro:shared-runner")

    monkeypatch.setattr(adapter_module, "CommonStrategyMarketFeed", _FailThreeThenStartFeed)
    monkeypatch.setattr(adapter_module, "sleep", lambda _seconds: None)

    processed = []
    monkeypatch.setattr(
        adapter, "_process_record",
        lambda record, callback_started_ns, generation: processed.append(
            (record, generation)
        ),
    )

    try:
        adapter.recover(max_attempts=3)
    except RuntimeError as exc:
        assert "recovery exhausted 3 attempts" in str(exc)
    else:
        raise AssertionError("three failed starts must exhaust bounded recovery")

    assert len(created) == 3
    assert all(feed.stopped for feed in created)
    assert local_feed.clear_calls == 6
    assert local_feed.callbacks == []
    assert adapter.feed is None
    assert adapter._callback_generation == 6
    assert adapter._recovery_attempts == 3
    assert adapter._recovery_failures == 3
    assert adapter.snapshot()["recovery"]["attempts_total"] == 3
    assert adapter.snapshot()["recovery"]["failures_total"] == 3
    assert adapter._last_error == (
        "RECOVERY_ATTEMPT_3_FAILED: simulated start failure 3"
    )
    assert adapter.signal_runner.snapshot()["enabled"] is False

    # All three failed registration callbacks remain replayable in this test
    # harness, but their captured generations must be rejected before work.
    for callback in registered_callbacks:
        callback(object())
    assert processed == []

    # A deliberate operator ON starts a fresh local consumer, advancing the
    # generation once. Historical retry counters remain cumulative diagnostics.
    result = adapter.start()

    assert result["status"] == "RUNNING"
    assert len(created) == 4
    assert created[3].stopped is False
    assert len(local_feed.callbacks) == 1
    assert adapter.feed is created[3]
    assert adapter._callback_generation == 7
    assert adapter.signal_runner._consumer_generation == 7
    assert adapter._recovery_attempts == 3
    assert adapter._recovery_failures == 3
    assert adapter.snapshot()["recovery"]["attempts_total"] == 3
    assert adapter.snapshot()["recovery"]["failures_total"] == 3
    assert adapter._last_error is None

    for callback in registered_callbacks[:3]:
        callback(object())
    assert processed == []
    accepted_record = object()
    registered_callbacks[3](accepted_record)
    assert processed == [(accepted_record, 7)]
