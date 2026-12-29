from types import SimpleNamespace
from time import time_ns

import pytest

from app.scanner.iv_skew_flip.shared_runner_feed import (
    IVSharedRunnerOptionFeedAdapter,
    IVSharedRunnerSpotFeedAdapter,
)
from app.scanner.iv_skew_flip.universe import (
    ResolvedOptionContract,
    ResolvedOptionUniverse,
)


class FakeSharedState:
    def __init__(self, records):
        self.records = list(records)

    def records_snapshot(self):
        raise AssertionError("IV adapter should use indexed raw accessors")

    def latest_records_for_instruments(self, instrument_type, underlyings):
        symbols = {str(item).upper() for item in underlyings}
        return [
            row for row in self.records
            if str(row.get("instrument_type", "")).lower() == instrument_type
            and str(row.get("underlying", "")).upper() in symbols
        ]

    def latest_records_for_tokens(self, tokens, *, exchange=None, segment=None):
        requested = {str(token) for token in tokens}
        return [
            row for row in self.records
            if str(row.get("token", "")) in requested
            and (exchange is None or str(row.get("exchange", "NFO")).upper() == exchange)
            and (segment is None or str(row.get("segment", "NFO")).upper() == segment)
        ]


class FakeSharedRunner:
    def __init__(self, records, descriptors):
        self.state = FakeSharedState(records)
        self.lifecycle = SimpleNamespace(
            option_descriptors=lambda: tuple(descriptors),
        )
        self.stop_calls = 0

    def snapshot(self):
        return {"enabled": True, "initial_option_bootstrap_done": True}

    def stop(self):
        self.stop_calls += 1


def make_universe(underlying="BANKNIFTY", expiry="2026-11-26"):
    contracts = []
    strikes = tuple(58100.0 + offset * 100.0 for offset in range(-5, 6))
    for strike in strikes:
        for side in ("CE", "PE"):
            token = f"{underlying}-{int(strike)}-{side}"
            contracts.append(ResolvedOptionContract(
                symbol=token, token=token, exchange="NFO", expiry=expiry,
                strike=strike, option_type=side, lot_size=30,
            ))
    return ResolvedOptionUniverse(
        underlying=underlying, expiry_type="MONTHLY", expiry=expiry,
        spot_exchange="NSE", option_exchange="NFO", strike_step=100.0,
        atm_strike=58100.0, strikes=strikes, contracts=tuple(contracts),
    )


def make_records(universe, now):
    records = [
        {
            "instrument_type": "index", "underlying": "NIFTY",
            "timestamp_ns": now, "exchange_timestamp_ns": now, "ltp": 24000.0,
        },
        {
            "instrument_type": "index", "underlying": "BANKNIFTY",
            "timestamp_ns": now, "exchange_timestamp_ns": now, "ltp": 58125.0,
        },
    ]
    for contract in universe.contracts:
        records.append({
            "instrument_type": "option",
            "underlying": universe.underlying,
            "expiry": universe.expiry,
            "token": contract.token,
            "strike": contract.strike,
            "option_type": contract.option_type,
            "timestamp_ns": now,
            "exchange_timestamp_ns": now,
            "ltp": 120.0,
            "bid": 119.0,
            "ask": 121.0,
            "bid_qty": 100,
            "ask_qty": 120,
            "oi": 50000,
            "volume": 1000,
            "fresh": True,
        })
    return records


def make_descriptors(universe):
    return [
        SimpleNamespace(
            key=SimpleNamespace(token=contract.token),
            underlying=universe.underlying,
            expiry=universe.expiry,
            strike=contract.strike,
            option_type=contract.option_type,
            lot_size=contract.lot_size,
        )
        for contract in universe.contracts
    ]


def test_shared_runner_spot_adapter_reads_both_indices_without_owning_subscriptions():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    adapter = IVSharedRunnerSpotFeedAdapter(shared_runner=runner, clock_ns=lambda: now)

    result = adapter.start(object(), ("NIFTY", "BANKNIFTY"))
    assert result["status"] == "ATTACHED"
    assert adapter.spot_snapshot("NIFTY").price == 24000.0
    assert adapter.spot_snapshot("BANKNIFTY").price == 58125.0
    assert adapter.snapshot()["signals_allowed"] is True

    adapter.stop()
    assert runner.stop_calls == 0


def test_shared_runner_option_adapter_reads_only_the_requested_bank_monthly_window():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )

    attached = adapter.start(universe)
    assert attached["status"] == "ATTACHED"
    assert attached["contract_count"] == 22
    assert attached["owns_subscriptions"] is False
    quotes = adapter.latest_quotes()
    assert len(quotes) == 22
    assert {quote.underlying for quote in quotes} == {"BANKNIFTY"}
    assert {quote.expiry for quote in quotes} == {"2026-11-26"}
    quote_health = adapter.snapshot()
    assert quote_health["status"] == "LIVE"
    assert quote_health["two_sided_quote_contracts"] == 22
    assert quote_health["fresh_without_two_sided_quote"] == 0
    assert quote_health["quote_quality_status"] == "TWO_SIDED_QUOTES_AVAILABLE"

    adapter.stop()
    assert runner.stop_calls == 0


def test_shared_runner_option_adapter_rejects_legacy_banknifty_pm3_universe():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    legacy = SimpleNamespace(
        underlying="BANKNIFTY",
        expiry=universe.expiry,
        contracts=tuple(
            contract for contract in universe.contracts
            if contract.strike in universe.strikes[2:-2]
        ),
    )
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )

    with pytest.raises(RuntimeError, match="UNIVERSE_SIZE_MISMATCH"):
        adapter.start(legacy)
    assert adapter.latest_quotes() == ()
    assert runner.stop_calls == 0


def test_shared_runner_option_adapter_fails_closed_on_expiry_or_token_mismatch():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    descriptors = make_descriptors(universe)
    runner = FakeSharedRunner(records, descriptors)
    wrong_expiry = make_universe(expiry="2026-12-31")
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )

    with pytest.raises(RuntimeError, match="UNIVERSE_MISMATCH|EXPIRY_MISMATCH"):
        adapter.start(wrong_expiry)
    assert adapter.latest_quotes() == ()
    assert runner.stop_calls == 0



def test_shared_runner_spot_adapter_fails_closed_when_shared_runner_is_off():
    class StoppedRunner(FakeSharedRunner):
        def snapshot(self):
            return {"enabled": False, "initial_option_bootstrap_done": False}

    universe = make_universe()
    runner = StoppedRunner(make_records(universe, time_ns()), make_descriptors(universe))
    adapter = IVSharedRunnerSpotFeedAdapter(shared_runner=runner)

    with pytest.raises(RuntimeError, match="SHARED_RUNNER_NOT_READY"):
        adapter.start(object(), ("NIFTY", "BANKNIFTY"))
    assert adapter.snapshot()["status"] == "STOPPED"
    assert runner.stop_calls == 0


def test_shared_runner_option_snapshot_deduplicates_tokens_and_reports_missing_contracts():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    # Drop one required contract, then duplicate another contract's row. A
    # raw-row counter would incorrectly report all six contracts as fresh.
    option_rows = [row for row in records if row.get("instrument_type") == "option"]
    missing_token = universe.contracts[-1].token
    records = [
        row for row in records
        if row.get("token") != missing_token
    ]
    duplicate = dict(next(row for row in option_rows if row.get("token") == universe.contracts[0].token))
    duplicate["timestamp_ns"] = now + 1
    records.append(duplicate)
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now + 1,
    )
    adapter.start(universe)

    snapshot = adapter.snapshot(now_ns=now + 1)
    assert snapshot["status"] == "PARTIAL"
    assert snapshot["expected_contracts"] == 22
    assert snapshot["fresh_contracts"] == 21
    assert snapshot["available_contracts"] == 21
    assert snapshot["missing_observation_contracts"] == 1
    assert snapshot["missing_contracts"] == 1
    assert snapshot["missing_tokens"] == [missing_token]
    assert len(adapter.latest_quotes()) == 21


def test_shared_runner_option_adapter_rejects_wrong_strike_but_keeps_stale_valid_ticks():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    option_rows = [row for row in records if row.get("instrument_type") == "option"]
    wrong_identity = next(row for row in option_rows if row["token"] == universe.contracts[0].token)
    wrong_identity["strike"] = wrong_identity["strike"] + 100.0
    stale = next(row for row in option_rows if row["token"] == universe.contracts[1].token)
    stale["timestamp_ns"] = now - 10_000_000_000
    stale["exchange_timestamp_ns"] = now - 10_000_000_000
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )
    adapter.start(universe)

    snapshot = adapter.snapshot(now_ns=now)
    assert snapshot["status"] == "PARTIAL"
    assert snapshot["expected_contracts"] == 22
    assert snapshot["fresh_contracts"] == 20
    assert snapshot["available_contracts"] == 21
    assert snapshot["missing_observation_contracts"] == 1
    assert snapshot["missing_contracts"] == 2
    quotes = adapter.latest_quotes()
    assert len(quotes) == 21
    assert universe.contracts[1].token in {quote.token for quote in quotes}


def test_shared_runner_option_adapter_rejects_descriptor_token_with_wrong_contract_metadata():
    now = time_ns()
    universe = make_universe()
    descriptors = make_descriptors(universe)
    descriptors[0].strike += 100.0
    runner = FakeSharedRunner(make_records(universe, now), descriptors)
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )

    with pytest.raises(RuntimeError, match="CONTRACT_IDENTITY_MISMATCH"):
        adapter.start(universe)
    assert adapter.latest_quotes() == ()
    assert runner.stop_calls == 0


def test_shared_runner_option_adapter_recovers_after_quote_gap_without_resubscription():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now + 20_000_000_000,
        max_quote_age_seconds=5.0,
    )
    adapter.start(universe)

    # Simulate a quote silence while the shared runner remains enabled. Age is
    # diagnostic only; the last identity-valid quotes remain available.
    gap_snapshot = adapter.snapshot(now_ns=now + 20_000_000_000)
    assert gap_snapshot["status"] == "LAST_KNOWN"
    assert gap_snapshot["available_contracts"] == 22
    assert gap_snapshot["missing_observation_contracts"] == 0
    assert len(adapter.latest_quotes()) == 22

    # Shared runner reconnects and publishes fresh records. The IV adapter is
    # a read-only view, so it recovers from the new state without start()/stop().
    runner.state.records = make_records(universe, now + 21_000_000_000)
    assert adapter.snapshot(now_ns=now + 21_000_000_000)["status"] == "LIVE"
    assert len(adapter.latest_quotes()) == 22
    assert runner.stop_calls == 0


def test_failed_banknifty_expiry_rotation_detaches_previous_shared_universe():
    now = time_ns()
    current = make_universe(expiry="2026-11-26")
    next_expiry = make_universe(expiry="2026-12-31")
    runner = FakeSharedRunner(make_records(current, now), make_descriptors(current))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )
    adapter.start(current)
    assert len(adapter.latest_quotes()) == 22

    # The shared runner has not rotated yet. A failed attempt to attach the
    # next expiry must not leak the previous expiry's still-fresh quotes.
    with pytest.raises(RuntimeError, match="UNIVERSE_MISMATCH|EXPIRY_MISMATCH"):
        adapter.start(next_expiry)
    assert adapter.latest_quotes() == ()
    assert adapter.resolved_universe() is None
    assert adapter.snapshot()["status"] == "STOPPED"
    assert runner.stop_calls == 0

def test_shared_runner_disconnect_invalidates_cached_spot_quotes_until_recovery():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    runner.enabled = True
    runner.snapshot = lambda: {
        "enabled": runner.enabled,
        "initial_option_bootstrap_done": runner.enabled,
    }
    adapter = IVSharedRunnerSpotFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start(object(), ("NIFTY", "BANKNIFTY"))

    assert adapter.spot_snapshot("NIFTY") is not None
    runner.enabled = False
    assert adapter.spot_snapshot("NIFTY") is None
    disconnected = adapter.snapshot()
    assert disconnected["status"] == "WAITING_FOR_SHARED_RUNNER"
    assert disconnected["signals_allowed"] is False
    assert disconnected["spot"]["NIFTY"]["fresh"] is False
    assert disconnected["spot"]["BANKNIFTY"]["quote_status"] == "SHARED_RUNNER_UNAVAILABLE"

    runner.enabled = True
    assert adapter.spot_snapshot("NIFTY") is not None
    assert adapter.snapshot()["signals_allowed"] is True
    assert runner.stop_calls == 0


def test_shared_runner_disconnect_invalidates_cached_option_quotes_until_recovery():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    runner.enabled = True
    runner.snapshot = lambda: {
        "enabled": runner.enabled,
        "initial_option_bootstrap_done": runner.enabled,
    }
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now,
    )
    adapter.start(universe)

    assert len(adapter.latest_quotes()) == len(universe.contracts)
    runner.enabled = False
    assert adapter.latest_quotes() == ()
    disconnected = adapter.snapshot()
    assert disconnected["status"] == "WAITING_FOR_SHARED_RUNNER"
    assert disconnected["fresh_contracts"] == 0
    assert disconnected["missing_contracts"] == len(universe.contracts)

    runner.enabled = True
    assert adapter.snapshot()["status"] == "LIVE"
    assert len(adapter.latest_quotes()) == len(universe.contracts)
    assert runner.stop_calls == 0


def test_shared_runner_spot_adapter_never_rewinds_to_an_older_cached_tick():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    records.extend([
        {"instrument_type": "index", "underlying": "NIFTY",
         "timestamp_ns": now - 1_000_000_000, "ltp": 23900.0},
        {"instrument_type": "index", "underlying": "BANKNIFTY",
         "timestamp_ns": now - 1_000_000_000, "ltp": 58000.0},
    ])
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerSpotFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start(object(), ("NIFTY", "BANKNIFTY"))

    assert adapter.spot_snapshot("NIFTY").price == 24000.0
    assert adapter.spot_snapshot("BANKNIFTY").price == 58125.0

def test_shared_runner_spot_adapter_stop_disables_signal_eligibility():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    adapter = IVSharedRunnerSpotFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start(object(), ("NIFTY", "BANKNIFTY"))

    assert adapter.spot_snapshot("NIFTY") is not None
    adapter.stop()

    assert adapter.spot_snapshot("NIFTY") is None
    stopped = adapter.snapshot()
    assert stopped["status"] == "STOPPED"
    assert stopped["signals_allowed"] is False
    assert stopped["spot"]["NIFTY"]["fresh"] is False
    # Last-known values remain available for diagnostics, not for live signals.
    assert stopped["spot"]["NIFTY"]["price"] == 24000.0
    assert runner.stop_calls == 0


def test_shared_runner_spot_adapter_rejects_local_timestamp_fallback():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    next(row for row in records if row.get("underlying") == "NIFTY")["exchange_timestamp_ns"] = None
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerSpotFeedAdapter(shared_runner=runner, clock_ns=lambda: now)
    adapter.start(object(), ("NIFTY", "BANKNIFTY"))

    assert adapter.spot_snapshot("NIFTY") is None
    assert adapter.spot_snapshot("BANKNIFTY") is not None
    assert adapter.snapshot()["signals_allowed"] is False


def test_shared_runner_option_adapter_rejects_local_timestamp_fallback():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    target = next(row for row in records if row.get("instrument_type") == "option")
    target["exchange_timestamp_ns"] = None
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: now,
    )
    adapter.start(universe)

    snapshot = adapter.snapshot(now_ns=now)
    assert snapshot["status"] == "PARTIAL"
    assert snapshot["fresh_contracts"] == 21
    assert target["token"] in snapshot["missing_tokens"]
    assert len(adapter.latest_quotes()) == 21


def test_shared_runner_option_adapter_retains_oi_across_price_only_ticks_with_original_timestamp():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
        clock_ns=lambda: now + 1_000_000_000,
    )
    adapter.start(universe)

    first = adapter.latest_quotes()
    assert len(first) == len(universe.contracts)
    assert all(item.oi == 50000 for item in first)
    assert all(item.oi_timestamp_ns == now for item in first)

    # A later price/depth-only shared record must not erase OI or refresh its age.
    for row in runner.state.records:
        if row.get("instrument_type") == "option":
            row["timestamp_ns"] = now + 1_000_000_000
            row["exchange_timestamp_ns"] = now + 1_000_000_000
            row["ltp"] = 121.0
            row["oi"] = None

    second = adapter.latest_quotes()
    assert len(second) == len(universe.contracts)
    assert all(item.ltp == 121.0 for item in second)
    assert all(item.oi == 50000 for item in second)
    assert all(item.oi_timestamp_ns == now for item in second)

def test_option_attach_cannot_resurrect_after_concurrent_stop():
    from threading import Event, Thread

    now = time_ns()
    universe = make_universe()
    descriptors = make_descriptors(universe)
    runner = FakeSharedRunner(make_records(universe, now), descriptors)
    entered = Event()
    release = Event()
    calls = 0

    def controlled_descriptors():
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            assert release.wait(timeout=3)
        return tuple(descriptors)

    runner.lifecycle.option_descriptors = controlled_descriptors
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: now,
    )
    errors = []

    def attach():
        try:
            adapter.start(universe)
        except Exception as exc:
            errors.append(exc)

    thread = Thread(target=attach)
    thread.start()
    assert entered.wait(timeout=2)
    adapter.stop()
    release.set()
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert len(errors) == 1
    assert "ATTACH_SUPERSEDED" in str(errors[0])
    assert adapter.resolved_universe() is None
    assert adapter.latest_quotes() == ()
    assert runner.stop_calls == 0


def test_option_attach_generation_prevents_older_rotation_overwriting_newer():
    from threading import Event, Thread

    now = time_ns()
    older = make_universe(expiry="2026-11-26")
    newer = make_universe(expiry="2026-12-31")
    runner = FakeSharedRunner(make_records(newer, now), make_descriptors(newer))
    entered = Event()
    release = Event()
    calls = 0

    def controlled_descriptors():
        nonlocal calls
        calls += 1
        if calls == 1:
            entered.set()
            assert release.wait(timeout=3)
        return tuple(make_descriptors(newer))

    runner.lifecycle.option_descriptors = controlled_descriptors
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: now,
    )
    errors = []

    def attach_old():
        try:
            adapter.start(older)
        except Exception as exc:
            errors.append(exc)

    thread = Thread(target=attach_old)
    thread.start()
    assert entered.wait(timeout=2)
    attached = adapter.start(newer)
    release.set()
    thread.join(timeout=2)

    assert attached["status"] == "ATTACHED"
    assert not thread.is_alive()
    assert len(errors) == 1
    assert "ATTACH_SUPERSEDED" in str(errors[0])
    assert adapter.resolved_universe() is newer
    assert len(adapter.latest_quotes()) == len(newer.contracts)


def test_option_observation_history_skips_malformed_contract_metadata():
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    valid = make_records(universe, now)[2]
    malformed = dict(valid)
    malformed["strike"] = "not-a-strike"
    runner.state.observation_history_for_tokens = lambda tokens, **kwargs: (malformed, valid)
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: now,
    )
    adapter.start(universe)

    history = adapter.observation_history()
    assert len(history) == 1
    assert history[0].token == valid["token"]



def test_projection_builds_each_quote_once_and_invalid_page_is_not_partially_published(monkeypatch):
    from dataclasses import replace
    from threading import Thread
    from time import monotonic, sleep
    from app.market_data.contracts import (
        InstrumentKey, InstrumentType, MarketDataRecord, OptionType,
    )

    universe = make_universe()
    runner = FakeSharedRunner([], make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="BANKNIFTY_MONTHLY")
    adapter.start(universe)
    generation = adapter._attachment_generation
    contract = universe.contracts[0]
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", contract.token),
        symbol=contract.symbol, instrument_type=InstrumentType.OPTION,
        timestamp_ns=10_000_000, underlying=universe.underlying,
        expiry=universe.expiry, strike=contract.strike,
        option_type=OptionType(contract.option_type), ltp=120.0,
        bid=119.0, ask=121.0, oi=100, volume=50,
    )
    wrong_expiry = replace(record, expiry="2027-01-28")
    with pytest.raises(RuntimeError, match="IV_PROJECTION_SUPERSEDED"):
        adapter._on_projection_batch((record, wrong_expiry), universe, generation, lambda: False)
    assert not adapter._event_history
    assert adapter.projection_batch() is None

    original = adapter._record_row
    conversions = []
    errors = []
    def observe_conversion(source):
        conversions.append(source.timestamp_ns)
        return original(source)
    monkeypatch.setattr(adapter, "_record_row", observe_conversion)
    second = replace(record, timestamp_ns=20_000_000, oi=101)
    def project():
        try:
            adapter._on_projection_batch((record, second), universe, generation, lambda: False)
        except BaseException as exc:
            errors.append(exc)

    worker = Thread(target=project)
    worker.start()
    try:
        deadline = monotonic() + 2.0
        pending = None
        while monotonic() < deadline:
            pending = adapter.projection_batch()
            if pending is not None:
                break
            sleep(0.005)
        assert pending is not None
        assert conversions == [record.timestamp_ns, second.timestamp_ns]
        assert [quote.timestamp_ns for quote in pending[1]] == [record.timestamp_ns, second.timestamp_ns]
        assert len(adapter._event_history) == 2
        assert adapter._oi_by_token[contract.token] == 101
        adapter.acknowledge_projection(pending[0])
        worker.join(2.0)
        assert not worker.is_alive() and errors == []
    finally:
        adapter.stop()
        worker.join(2.0)


def test_projection_filter_uses_lightweight_roster_guard_and_skips_unrelated_rows(monkeypatch):
    universe = make_universe()
    descriptors = make_descriptors(universe)
    runner = FakeSharedRunner([], descriptors)
    generation = [1]
    calls = []
    def option_roster():
        calls.append(True)
        return {"enabled": True, "initial_option_bootstrap_done": True,
                "run_generation": generation[0], "option_descriptors": tuple(descriptors)}
    runner.strategy_option_roster_snapshot = option_roster
    def full_snapshot():
        raise AssertionError("full shared state must not be needed for an IV roster guard")
    runner.strategy_universe_snapshot = full_snapshot
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="BANKNIFTY_MONTHLY")
    adapter.start(universe)
    assert adapter.attachment_matches(universe)
    contract = universe.contracts[0]
    mapping = {str(item.token): item for item in universe.contracts}
    attach_generation = adapter._attachment_generation
    original = adapter._record_row
    conversions = []
    def row(record):
        conversions.append(record)
        return original(record)
    monkeypatch.setattr(adapter, "_record_row", row)
    unrelated = SimpleNamespace(instrument=SimpleNamespace(token="unrelated"))
    valid = SimpleNamespace(instrument=SimpleNamespace(token=contract.token), instrument_type="option",
        underlying=universe.underlying, expiry=universe.expiry, strike=contract.strike,
        option_type=contract.option_type, timestamp_ns=10_000)
    assert not adapter._projection_matches(unrelated, universe, attach_generation, mapping)
    assert conversions == []
    assert adapter._projection_matches(valid, universe, attach_generation, mapping)
    assert conversions == [valid]
    generation[0] += 1
    assert not adapter.attachment_matches(universe)
    with pytest.raises(RuntimeError, match="IV_PROJECTION_SUPERSEDED"):
        adapter._assert_projection_current(universe, attach_generation)
    assert calls


def test_signal_inputs_single_indexed_read_preserves_last_known_and_partial_coverage(monkeypatch):
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now-90_000_000_000), make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
                                              clock_ns=lambda:now)
    adapter.start(universe)
    original = runner.state.latest_records_for_tokens
    calls = []
    def counted(*args, **kwargs):
        calls.append(True)
        return original(*args, **kwargs)
    monkeypatch.setattr(runner.state, "latest_records_for_tokens", counted)
    def forbidden():
        pytest.fail("signal path must not construct durable consumer UI diagnostics")
    monkeypatch.setattr(adapter, "_durable_consumer_diagnostics", forbidden)
    coverage, quotes = adapter.signal_inputs(now_ns=now)
    assert len(calls)==1
    assert coverage == {"status":"LAST_KNOWN","expected_contracts":22,"available_contracts":22}
    assert all(q.oi==50000 and q.timestamp_ns==now-90_000_000_000 for q in quotes)
    runner.state.records = [row for row in runner.state.records if row.get("token") != universe.contracts[-1].token]
    coverage, quotes = adapter.signal_inputs(now_ns=now)
    assert len(calls)==2 and coverage["available_contracts"]==len(quotes)==21
    adapter.stop()
    assert adapter.signal_inputs(now_ns=now)[1]==()
    assert len(calls)==2


def test_signal_inputs_discards_capture_if_attachment_retires_during_read(monkeypatch):
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
                                              clock_ns=lambda:now)
    adapter.start(universe)
    original = runner.state.latest_records_for_tokens
    def retired(*args, **kwargs):
        rows = original(*args, **kwargs)
        adapter.stop()
        return rows
    monkeypatch.setattr(runner.state, "latest_records_for_tokens", retired)
    coverage, quotes = adapter.signal_inputs(now_ns=now)
    assert coverage["available_contracts"]==0 and quotes==()


def test_delayed_durable_oi_cannot_rewind_price_only_latest_quote():
    """Keep delayed observations for history, but never rewind current OI."""
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType

    now = time_ns()
    universe = make_universe()
    contract = universe.contracts[0]
    records = make_records(universe, now)
    for row in records:
        if row.get("token") == contract.token:
            row["oi"] = None
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: now)
    adapter.start(universe)
    try:
        def record(stamp, oi):
            return MarketDataRecord(
                instrument=InstrumentKey("NFO", "NFO", contract.token),
                symbol=contract.symbol, instrument_type=InstrumentType.OPTION,
                timestamp_ns=stamp, exchange_timestamp_ns=stamp, ltp=120.0,
                oi=oi, underlying=universe.underlying, expiry=universe.expiry,
                strike=contract.strike, option_type=OptionType(contract.option_type),
                lot_size=contract.lot_size)
        newer = record(now - 1_000_000_000, 12000)
        older = record(now - 2_000_000_000, 9000)
        for event in (newer, older, older):
            adapter._on_durable_record(event, universe, adapter._attachment_generation)
        quote = next(q for q in adapter.latest_quotes() if q.token == contract.token)
        assert quote.timestamp_ns == now
        assert quote.oi == 12000
        assert quote.oi_timestamp_ns == newer.timestamp_ns
        assert len(adapter._event_history) == 2
        assert {q.timestamp_ns for q in adapter._event_history} == {newer.timestamp_ns, older.timestamp_ns}
    finally:
        adapter.stop()


def test_projection_sampling_uses_latest_quotes_without_copying_full_history(monkeypatch):
    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    registrations = []
    runner.register_durable_consumer = lambda *args, **kwargs: None
    runner.register_durable_projection_consumer = lambda *args, **kwargs: registrations.append(args)
    runner.unregister_consumer = lambda *args, **kwargs: True
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", journal=object(),
        clock_ns=lambda: now)
    adapter.start(universe)
    try:
        assert len(registrations) == 1
        expected = adapter.latest_quotes()
        assert len(expected) == 22
        def reject_history():
            raise AssertionError("projection sampling copied full history")
        monkeypatch.setattr(adapter, "observation_history", reject_history)
        assert adapter.sampling_observations() == expected
    finally:
        adapter.stop()


def test_live_only_reads_accepted_memory_without_sqlite_projection_and_reuses_quotes(monkeypatch):
    from dataclasses import replace
    from app.market_data.contracts import (
        InstrumentKey, InstrumentType, MarketDataRecord, OptionType,
    )

    now = time_ns()
    universe = make_universe()
    runner = FakeSharedRunner(make_records(universe, now), make_descriptors(universe))
    contract = universe.contracts[0]
    latest = MarketDataRecord(
        InstrumentKey("NFO", "NFO", contract.token), contract.symbol,
        InstrumentType.OPTION, now, exchange_timestamp_ns=now,
        underlying=universe.underlying, expiry=universe.expiry,
        strike=contract.strike, option_type=OptionType(contract.option_type),
        ltp=121., bid=120., ask=122., oi=1000, volume=2000,
    )
    delayed = replace(latest, timestamp_ns=now-2_000_000_000,
                      exchange_timestamp_ns=now-2_000_000_000)
    synthetic = replace(latest, timestamp_ns=now-1, exchange_timestamp_ns=None)
    records = [delayed, synthetic, latest]
    counts = {latest.instrument.value: 3}
    runner.state.observation_live_window_for_tokens = lambda *args, **kwargs: (tuple(records), dict(counts))
    def forbidden(*args, **kwargs):
        raise AssertionError("live IV must not open a journal replay consumer")
    runner.register_durable_consumer = forbidden
    runner.register_durable_projection_consumer = forbidden
    runner.state.observation_history_for_tokens = forbidden
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: now)
    assert adapter.start(universe)["delivery"] == "LIVE_SHARED_RUNNER_MEMORY"
    try:
        first = adapter.observation_history()
        assert [q.timestamp_ns for q in first] == [delayed.timestamp_ns, latest.timestamp_ns]
        second = adapter.observation_history()
        assert first[0] is second[0] and first[1] is second[1]
        # A genuinely late arrival is retained despite a larger prior source stamp.
        older = replace(latest, timestamp_ns=now-3_000_000_000, exchange_timestamp_ns=now-3_000_000_000)
        records.insert(0, older)
        counts[latest.instrument.value] += 1
        observed = adapter.sampling_observations()
        assert len({q.token for q in observed}) == len(universe.contracts)
        assert (contract.token, older.timestamp_ns) in {(q.token,q.timestamp_ns) for q in observed}
        assert adapter.projection_batch() is None
        assert adapter.snapshot()["sampling_source"] == "SHARED_RUNNER_MEMORY"
        assert not adapter.snapshot()["durable_consumer"]["durable_replay"]
        assert adapter.snapshot()["durable_consumer"]["live_window_unseen_observations"] == 0
        # Simulate accepted events that aged out before this sampler read.
        # Do not confuse this explicit live-window gap with raw recorder loss.
        counts[latest.instrument.value] += 5
        records[:] = [latest]
        assert len(adapter.observation_history()) == 1
        assert len(adapter._live_reference_cache) == 1
        assert adapter.snapshot()["durable_consumer"]["live_window_unseen_observations"] == 5
        adapter.observation_history()
        assert adapter.snapshot()["durable_consumer"]["live_window_unseen_observations"] == 5
    finally:
        adapter.stop()
    assert not adapter._live_reference_cache


def test_advisory_book_requires_provenance_from_same_raw_level():
    now = time_ns()
    universe = make_universe()
    records = make_records(universe, now)
    first, second, third = records[2:5]
    raw = {"best_5_buy_data": [{"price": 11900, "quantity": 100}],
           "best_5_sell_data": [{"price": 12100, "quantity": 120}],
           "volume_trade_for_the_day": 1000}
    first["payload"] = raw
    second["payload"] = {**raw, "best_5_buy_data": [
        {"price":11900, "quantity":0}, {"price":11800,"quantity":100}]}
    third["payload"] = {**raw, "volume_trade_for_the_day": 999}
    runner = FakeSharedRunner(records, make_descriptors(universe))
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="BANKNIFTY_MONTHLY",
                                               clock_ns=lambda: now)
    adapter.start(universe)
    _, quotes = adapter.signal_inputs(now_ns=now)
    by_token = {q.token:q for q in quotes}
    q1,q2,q3 = [by_token[r["token"]] for r in (first,second,third)]
    assert q1.depth_same_level_verified and q1.day_volume_counter_verified
    assert not q2.depth_same_level_verified and q2.day_volume_counter_verified
    assert q3.depth_same_level_verified and not q3.day_volume_counter_verified
    assert not by_token[records[5]["token"]].depth_same_level_verified
    assert q1.mark == q2.mark == q3.mark == 120.0
    assert all(not q.depth_same_level_verified for q in adapter.latest_quotes())
    adapter.stop()
