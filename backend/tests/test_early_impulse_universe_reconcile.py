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
                "ce_key": adapter._option_keys[0],
                "pe_key": adapter._option_keys[1],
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
