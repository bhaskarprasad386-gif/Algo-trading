"""Regression tests for the shared-feed/IV scanner audit; no external broker."""
from dataclasses import replace
from datetime import datetime
from threading import Condition, Event, RLock, Thread
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from app.market_data.shared_index_option_selection import select_locked_index_options
from app.scanner.iv_skew_flip.angelone_option_snapshot import _greek_key, _greek_token_matches
from app.scanner.iv_skew_flip.broker_iv import AngelOneBrokerIVCache
from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner.iv_skew_flip.shared_runner_feed import IVSharedRunnerOptionFeedAdapter
from app.scanner.iv_skew_flip.universe import resolve_shared_option_universe

IST = ZoneInfo("Asia/Kolkata")
NOW = 1_800_000_000_000_000_000
DATE = datetime(2026, 11, 6, 10, tzinfo=IST)
EXPIRY = "2026-11-12"
CFG = ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8)


def _descriptors(center=22000):
    return tuple(InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", f"{strike}-{side}"),
        symbol=f"NIFTY{strike}{side}", instrument_type="option",
        exchange="NFO", segment="NFO", expiry=EXPIRY, strike=float(strike),
        option_type=side, lot_size=65, underlying="NIFTY", expiry_type="WEEKLY",
    ) for strike in range(center - 300, center + 301, 50) for side in ("CE", "PE"))


def _universe(descriptors):
    return resolve_shared_option_universe(descriptors, underlying="NIFTY",
                                          expiry_type="WEEKLY", strike_count=13)


def test_shared_midpoint_matches_frozen_iv_upper_tie_rule():
    rows = [
        {"name": "NIFTY", "exch_seg": "NFO", "instrumenttype": "OPTIDX",
         "expiry": "12NOV2026", "strike": strike * 100,
         "symbol": f"NIFTY{strike}{side}", "token": f"{strike}-{side}", "lotsize": "65"}
        for strike in range(21500, 22501, 50) for side in ("CE", "PE")
    ]
    selection = select_locked_index_options(rows, underlying="NIFTY",
        expiry=EXPIRY, spot_price=22025)
    assert selection.atm_strike == 22050
    assert {c.token for c in selection.contracts} == set(_universe(_descriptors(22050)).tokens)


class Owner:
    def __init__(self):
        self.descriptors = _descriptors()
        self.generation = 1
        self.state = SimpleNamespace(latest_records_for_tokens=lambda *args, **kw: ())
    def readiness_snapshot(self):
        return {"enabled": True, "initial_option_bootstrap_done": True}
    def strategy_universe_snapshot(self):
        return {**self.readiness_snapshot(), "run_generation": self.generation,
                "option_descriptors": self.descriptors}


def test_runtime_retries_detached_roster_even_when_spot_returns(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module
    owner = Owner()
    feed = IVSharedRunnerOptionFeedAdapter(shared_runner=owner, stream_id="NIFTY_WEEKLY")
    stream = "NIFTY_WEEKLY"
    old = _universe(owner.descriptors)
    feed.start(old)

    class Sampler:
        def __init__(self, **kwargs): pass
        def inherit_history(self, previous, universe): pass
        def start(self): pass
        def stop(self): pass

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", Sampler)
    rt = IVSkewFlipRuntime.__new__(IVSkewFlipRuntime)
    rt.shared_runner = owner
    rt._lock = RLock()
    rt._rows_by_stream = {stream: ()}
    rt._expiry_diagnostics = {}
    rt._universe_tokens = {stream: old.tokens}
    rt._option_feeds = {stream: feed}
    rt._samplers = {stream: Sampler()}
    rt._last_error = {}
    rt._previous_atm_iv_diff = {}
    rt._previous_atm_strike = {}
    rt._consumer_recovery = {}
    rt.broker_iv_cache = None
    rt.clock_ns = lambda: NOW
    rt.clock_datetime = lambda: DATE
    rt.spot_feed = SimpleNamespace(spot_snapshot=lambda symbol: SpotSnapshot(22000, NOW))
    rt._recover_failed_option_consumer = lambda *args: {"status": "DETACHED"}
    # A rotation snapshot races the authority: start() must fail closed.
    racing = {**owner.strategy_universe_snapshot(), "option_descriptors": _descriptors(22050)}
    rt._refresh_stream(stream, CFG, SpotSnapshot(22050, NOW), DATE, shared_snapshot=racing)
    assert not feed.attachment_matches(old)
    assert stream not in rt._universe_tokens
    assert "SHARED_RUNNER_UNIVERSE_MISMATCH" in rt._last_error[stream]
    # The old roster remains the actual owner, so a reversion must reattach.
    rt._refresh_stream(stream, CFG, SpotSnapshot(22000, NOW), DATE)
    assert feed.attachment_matches(old)
    assert rt._universe_tokens[stream] == old.tokens
    assert stream not in rt._last_error
    # Identical tokens from a new generation are not an old attachment.
    owner.generation += 1
    assert not feed.attachment_matches(old)


def test_runner_delayed_spot_preserves_monotonic_control_after_history_acceptance():
    submitted = []
    runner = SharedIndexMarketDataRunner.__new__(SharedIndexMarketDataRunner)
    runner.state = SimpleNamespace(on_record=lambda record: True, take_admission_sequence=lambda record: 1)
    runner._consumer_hub = SimpleNamespace(publish=lambda *args, **kwargs: None)
    runner._lock = RLock()
    runner._running = True
    runner._stopping = False
    runner._run_generation = 1
    runner._spot_records = {}
    runner._control_worker = SimpleNamespace(submit=lambda symbol, record, generation: submitted.append(record.timestamp_ns))
    for timestamp in (200, 100):
        record = MarketDataRecord(instrument=InstrumentKey("NSE", "NSE", "100"),
            symbol="NIFTY", instrument_type=InstrumentType.INDEX, timestamp_ns=timestamp,
            ltp=22000, underlying="NIFTY")
        assert runner._process_market_data_event(SimpleNamespace(record=record, owner_generation=1))
    assert runner._spot_records["NIFTY"].timestamp_ns == 200
    assert submitted == [200]


def test_broker_callback_admission_does_not_wait_for_lifecycle_lock():
    runner = SharedIndexMarketDataRunner.__new__(SharedIndexMarketDataRunner)
    runner._lock = RLock()
    runner._ingress_condition = Condition()
    runner._ingress_generation = 3
    runner._callbacks_inflight = 0
    received = Event()
    runner._event_transport = SimpleNamespace(enqueue=lambda record, owner_generation: received.set() or True)
    with runner._lock:
        worker = Thread(target=runner._on_record, args=(object(),))
        worker.start()
        assert received.wait(1)
    worker.join(1)
    assert not worker.is_alive()
    assert runner._callbacks_inflight == 0


def test_broker_iv_rejects_explicit_cross_contract_identity_and_invalid_duplicate():
    key = {"expiry": "12NOV2026", "strikePrice": 22000, "optionType": "CE"}
    assert _greek_key({**key, "name": "BANKNIFTY"}, EXPIRY, "NIFTY") is None
    assert not _greek_token_matches({**key, "symbolToken": "foreign"}, "22000-CE")
    assert _greek_key(key, EXPIRY, "NIFTY") == (22000.0, "CE")
    universe = _universe(_descriptors())
    payload = [
        {**key, "name": "BANKNIFTY", "impliedVolatility": 40},
        {**key, "symbolToken": "foreign", "impliedVolatility": 35},
        {**key, "name": "NIFTY", "impliedVolatility": 0},
        {**key, "name": "NIFTY", "symbolToken": "22000-CE", "impliedVolatility": 14.25},
    ]
    cache = AngelOneBrokerIVCache(client=SimpleNamespace(option_greeks=lambda *args: {"data": payload}), clock_ns=lambda: NOW)
    cache.set_universe("NIFTY_WEEKLY", universe)
    cache._fetch("NIFTY_WEEKLY", universe)
    q = _quote(NOW)
    enriched = cache.enrich_available("NIFTY_WEEKLY", (q,), NOW)
    assert enriched[0].broker_iv == 0.1425


def _quote(timestamp):
    return OptionQuote("NIFTY", EXPIRY, 22000.0, "CE", timestamp, 100.0,
                       99.0, 101.0, 12000, 100, "22000-CE", oi_timestamp_ns=timestamp)


def test_sampler_preserves_old_tick_identity_and_only_acks_projection_after_commit(monkeypatch):
    quotes = (_quote(NOW - 2_000_000_000), _quote(NOW - 1_000_000_000), _quote(NOW))
    ack = Event()
    source = SimpleNamespace(
        _universe=SimpleNamespace(expiry=EXPIRY),
        observation_history=lambda: quotes,
        projection_batch=lambda: (ack, quotes),
        acknowledge_projection=lambda identity: identity.set(),
    )
    sampler = IVOneSecondSampler(
        quote_source=source, spot_provider=lambda: SpotSnapshot(22000, NOW), config=CFG,
        clock_ns=lambda: NOW, clock_datetime=lambda: DATE,
        history_session_factory=lambda: None,
        quote_enricher=lambda values, sampled: tuple(replace(q, broker_iv=0.1425,
            iv_source="ANGEL_ONE", iv_timestamp_ns=sampled) for q in values),
    )
    sampler._history_loaded = True
    monkeypatch.setattr(sampler, "_prune_durable_history", lambda now: None)
    persisted = []
    def persist(samples):
        persisted.append(tuple(samples))
        if len(persisted) == 1:
            raise OSError("database unavailable")
        return len(samples)
    monkeypatch.setattr(sampler, "_persist_history", persist)
    sampler.sample_once()
    assert not ack.is_set()
    assert len(sampler.history_snapshot("22000-CE")) == 3
    sampler.sample_once()
    assert ack.is_set()
    by_time = {item.source_timestamp_ns: item for item in persisted[-1]}
    assert set(by_time) == {q.timestamp_ns for q in quotes}
    assert by_time[quotes[0].timestamp_ns].iv is None
    assert by_time[quotes[1].timestamp_ns].iv is None
    assert by_time[quotes[2].timestamp_ns].iv == 14.25


def test_delayed_durable_oi_cannot_rewind_price_only_live_quote():
    from app.market_data.contracts import OptionType
    owner = Owner()
    universe = _universe(owner.descriptors)
    feed = IVSharedRunnerOptionFeedAdapter(shared_runner=owner, stream_id="NIFTY_WEEKLY",
                                           clock_ns=lambda: NOW)
    feed.start(universe)
    def record(timestamp, oi):
        return MarketDataRecord(instrument=InstrumentKey("NFO", "NFO", "22000-CE"),
            symbol="NIFTY22000CE", instrument_type=InstrumentType.OPTION,
            timestamp_ns=timestamp, exchange_timestamp_ns=timestamp, ltp=100,
            oi=oi, underlying="NIFTY", expiry=EXPIRY, strike=22000,
            option_type=OptionType.CALL, lot_size=65)
    current = record(NOW, None)
    owner.state.latest_records_for_tokens = lambda *args, **kwargs: (current.as_dict(),)
    feed._on_durable_record(record(NOW - 1_000_000_000, 12000), universe, feed._attachment_generation)
    feed._on_durable_record(record(NOW - 2_000_000_000, 9000), universe, feed._attachment_generation)
    quote = feed.latest_quotes()[0]
    assert quote.oi == 12000
    assert quote.oi_timestamp_ns == NOW - 1_000_000_000


def test_projection_sampler_reader_uses_latest_instead_of_full_history(monkeypatch):
    owner = Owner()
    owner.register_durable_projection_consumer = lambda *args, **kw: None
    owner.register_durable_consumer = lambda *args, **kw: None
    universe = _universe(owner.descriptors)
    feed = IVSharedRunnerOptionFeedAdapter(shared_runner=owner, stream_id="NIFTY_WEEKLY",
                                          journal=object(), clock_ns=lambda: NOW)
    feed.start(universe)
    monkeypatch.setattr(feed, "observation_history", lambda: (_ for _ in ()).throw(AssertionError("full history scan")))
    monkeypatch.setattr(feed, "latest_quotes", lambda: (_quote(NOW),))
    assert feed.sampling_observations() == (_quote(NOW),)


def test_page_push_retries_resync_after_persistence_exception():
    from threading import Event
    from app.scanner.page_push_websocket import _PagePushPublisher
    calls = []
    repaired = Event()
    def persist(page, event, data):
        calls.append((page, event, data))
        if len(calls) <= 2:
            raise RuntimeError("injected storage failure")
        repaired.set()
        return True
    publisher = _PagePushPublisher(persist, capacity=4)
    try:
        assert publisher.publish("iv-skew-flip", "PATCH", {"value": 1})
        assert repaired.wait(3.0)
        publisher.close(timeout_seconds=3.0)
        state = publisher.snapshot()
        assert state["persistence_failures"] == 2
        assert state["pending_resync_pages"] == []
        assert state["queue_high_watermark"] >= 1
        assert state["max_persistence_ms"] >= state["last_persistence_ms"] >= 0
        assert calls[-1] == ("iv-skew-flip", "SNAPSHOT", {"snapshot_status": "UNAVAILABLE"})
    finally:
        publisher.close(timeout_seconds=3.0)


def test_failed_start_retains_state_until_workers_quiesce():
    from threading import Event, RLock
    from types import SimpleNamespace
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner._lock = RLock()
    runner._start_error = "injected startup failure"
    runner._control_worker_stopped = Event()
    cleared = []
    runner.state = SimpleNamespace(clear=lambda: cleared.append("state"))
    runner.derived_iv = SimpleNamespace(clear=lambda: cleared.append("derived"))
    runner._event_transport = SimpleNamespace(stop=lambda **kwargs: False)
    runner._instrument_recovery = SimpleNamespace(stop=lambda **kwargs: True)
    runner._consumer_hub = SimpleNamespace(stop=lambda **kwargs: True)
    runner._control_worker = SimpleNamespace(stop=lambda: True)
    runner.lifecycle = SimpleNamespace(stop=lambda: None)
    runner._cleanup_failed_start()
    assert cleared == []
    assert "state retained fail-closed" in runner._start_error
    runner._event_transport.stop = lambda **kwargs: True
    runner._cleanup_failed_start()
    assert cleared == ["state", "derived"]
