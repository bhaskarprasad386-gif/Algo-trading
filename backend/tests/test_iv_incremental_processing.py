"""Regression tests for IV incremental arrival cursors and live/persistence isolation."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from threading import Event
from time import monotonic, sleep, time_ns
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_option_selection import LOCKED_OPTION_STRIKE_COUNTS
from app.models.iv_option_observation import IVOptionObservation
from app.models.iv_spot_observation import IVSpotObservation
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner.iv_skew_flip.shared_runner_feed import IVSharedRunnerOptionFeedAdapter
from app.scanner.iv_skew_flip.spool_integration import DurableIVHistoryPipeline
from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse

IST = ZoneInfo("Asia/Kolkata")


@dataclass(frozen=True)
class _Descriptor:
    key: InstrumentKey
    symbol: str
    instrument_type: str
    underlying: str
    expiry: str
    strike: float | None
    option_type: str | None
    lot_size: int | None
    exchange: str = "NFO"
    segment: str = "NFO"
    expiry_type: str = "WEEKLY"


class _Runner:
    def __init__(self, state: SharedIndexMarketDataState, descriptors):
        self.state = state
        self._descriptors = list(descriptors)
        self.run_generation = 1
        self.lifecycle = self

    def primary_live_ready(self) -> bool:
        return True

    def readiness_snapshot(self) -> dict:
        return {
            "enabled": True,
            "initial_option_bootstrap_done": True,
            "run_generation": self.run_generation,
        }

    def strategy_option_roster_snapshot(self) -> dict:
        return {
            "enabled": True,
            "initial_option_bootstrap_done": True,
            "run_generation": self.run_generation,
            "option_descriptors": tuple(self._descriptors),
        }

    def option_descriptors(self):
        return tuple(self._descriptors)

    def future_descriptors(self):
        return ()

    def snapshot(self):
        return {"futures_active": False}

    def strategy_live_state(self):
        return self.state


def _make_universe(underlying: str, expiry: str, base_token: int, atm: float, step: float):
    count = LOCKED_OPTION_STRIKE_COUNTS[underlying]
    radius = (count - 1) // 2
    strikes = [atm + (i - radius) * step for i in range(count)]
    contracts = []
    descriptors = []
    idx = 0
    expiry_type = "WEEKLY" if underlying == "NIFTY" else "MONTHLY"
    for strike in strikes:
        for side in ("CE", "PE"):
            tok = str(base_token + idx)
            idx += 1
            sym = f"{underlying}{int(strike)}{side}"
            lot = 75 if underlying == "NIFTY" else 30
            contracts.append(ResolvedOptionContract(
                symbol=sym, token=tok, exchange="NFO", expiry=expiry,
                strike=strike, option_type=side, lot_size=lot,
            ))
            descriptors.append(_Descriptor(
                key=InstrumentKey("NFO", "NFO", tok), symbol=sym,
                instrument_type="option", underlying=underlying, expiry=expiry,
                strike=strike, option_type=side, lot_size=lot, expiry_type=expiry_type,
            ))
    uni = ResolvedOptionUniverse(
        underlying=underlying,
        expiry_type="WEEKLY" if underlying == "NIFTY" else "MONTHLY",
        expiry=expiry, spot_exchange="NSE", option_exchange="NFO",
        strike_step=step, atm_strike=atm,
        strikes=tuple(strikes), contracts=tuple(contracts),
    )
    return uni, descriptors


def _make_opt_record(underlying: str, contract: ResolvedOptionContract, ts_ns: int, *, ltp: float = 100.0, oi: int = 1000, seq: int | None = None):
    return MarketDataRecord(
        InstrumentKey("NFO", "NFO", contract.token),
        contract.symbol,
        InstrumentType.OPTION,
        ts_ns,
        exchange_timestamp_ns=ts_ns,
        underlying=underlying,
        expiry=contract.expiry,
        strike=contract.strike,
        option_type=OptionType(contract.option_type),
        ltp=ltp,
        bid=ltp - 0.5,
        ask=ltp + 0.5,
        bid_qty=100,
        ask_qty=100,
        oi=oi,
        volume=5000,
        provider_sequence_number=seq,
        provider_session_id="sess-1" if seq is not None else None,
    )


def test_incremental_processing_parity_with_full_history():
    base_ns = time_ns() - 600_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    for step in range(5):
        ts = base_ns + step * 60_000_000_000
        for c in uni.contracts:
            assert state.on_record(_make_opt_record("NIFTY", c, ts, ltp=100.0 + step, oi=1000 + step * 10))

    runner = _Runner(state, desc)
    inc_adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns + 300_000_000_000)
    full_adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns + 300_000_000_000)
    inc_adapter.start(uni)
    full_adapter.start(uni)

    now_ref = [base_ns + 300_000_000_000]
    inc_sampler = IVOneSecondSampler(
        quote_source=inc_adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, now_ref[0]),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ref[0],
        clock_datetime=lambda: fixed_dt,
    )
    # Force full-history path on full_adapter by shadowing incremental_sampling_observations
    full_adapter.incremental_sampling_observations = lambda: (full_adapter.sampling_observations(), (), False)
    full_sampler = IVOneSecondSampler(
        quote_source=full_adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, now_ref[0]),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ref[0],
        clock_datetime=lambda: fixed_dt,
    )

    inc_snap_1 = inc_sampler.sample_once()
    full_snap_1 = full_sampler.sample_once()
    assert inc_snap_1["sample_count"] == full_snap_1["sample_count"] == len(uni.contracts)
    assert inc_snap_1["oi_values"] == full_snap_1["oi_values"]

    # Push new tick on all contracts and compare second cycle
    now_ref[0] += 1_000_000_000
    for c in uni.contracts:
        assert state.on_record(_make_opt_record("NIFTY", c, now_ref[0], ltp=110.0, oi=1500))

    inc_snap_2 = inc_sampler.sample_once()
    full_snap_2 = full_sampler.sample_once()
    assert inc_snap_2["oi_values"] == full_snap_2["oi_values"]
    assert inc_snap_2["history_samples_by_token"] == full_snap_2["history_samples_by_token"]
    assert inc_sampler.oi_reference(uni.contracts[0].token, lookback_seconds=300) is not None
    assert (
        inc_sampler.oi_reference(uni.contracts[0].token, lookback_seconds=300).oi
        == full_sampler.oi_reference(uni.contracts[0].token, lookback_seconds=300).oi
    )


def test_incremental_delayed_and_same_timestamp_observations():
    base_ns = time_ns() - 10_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    c0 = uni.contracts[0]

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    t2 = base_ns + 2_000_000_000
    state.on_record(_make_opt_record("NIFTY", c0, t2, ltp=102.0, oi=2000, seq=2))

    runner = _Runner(state, desc)
    now_ref = [t2]
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: now_ref[0])
    adapter.start(uni)

    notified = [0]
    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, now_ref[0]),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ref[0],
        clock_datetime=lambda: fixed_dt,
        on_signal_change=lambda _s: notified.__setitem__(0, notified[0] + 1),
    )

    sampler.sample_once()
    sampler._notify_signal_change()
    assert sampler.snapshot()["live_samples"][0].ltp == 102.0

    # Delayed observation arrives with older timestamp t1 < t2
    t1 = base_ns + 1_000_000_000
    assert state.on_record(_make_opt_record("NIFTY", c0, t1, ltp=101.0, oi=1500, seq=1))
    now_ref[0] += 1_000_000_000
    sampler.sample_once()
    history = sampler.history_snapshot(c0.token)
    assert [item.source_timestamp_ns for item in history] == [t1, t2]
    # Live latest remains monotonic at t2
    assert sampler.snapshot()["live_samples"][0].source_timestamp_ns == t2

    # Same-timestamp distinct event arrives at t2 with updated LTP and seq=3
    assert state.on_record(_make_opt_record("NIFTY", c0, t2, ltp=105.5, oi=2100, seq=3))
    now_ref[0] += 1_000_000_000
    sampler.sample_once()
    sampler._notify_signal_change()
    assert sampler.snapshot()["live_samples"][0].ltp == 105.5
    assert notified[0] >= 2


def test_incremental_native_iv_changes_with_unchanged_option_timestamp():
    base_ns = time_ns() - 10_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    c0 = uni.contracts[0]

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", c0, base_ns, ltp=100.0, oi=1000))

    runner = _Runner(state, desc)
    now_ref = [base_ns]
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: now_ref[0])
    adapter.start(uni)

    iv_ref = [0.14]
    def enrich(quotes, sampled_at):
        return tuple(
            replace(q, broker_iv=iv_ref[0], iv_source="ANGEL_ONE", iv_timestamp_ns=sampled_at)
            for q in quotes
        )

    notifications = [0]
    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, now_ref[0]),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: now_ref[0],
        clock_datetime=lambda: fixed_dt,
        quote_enricher=enrich,
        on_signal_change=lambda _s: notifications.__setitem__(0, notifications[0] + 1),
    )
    snap1 = sampler.sample_once()
    sampler._notify_signal_change()
    assert snap1["iv_values"][c0.token] == 14.0

    # No new option WS tick arrives, but native IV changes from 0.14 to 0.18
    now_ref[0] += 1_000_000_000
    iv_ref[0] = 0.18
    snap2 = sampler.sample_once()
    sampler._notify_signal_change()
    assert snap2["iv_values"][c0.token] == 18.0
    assert notifications[0] == 2


def test_incremental_expiry_rollover_and_generation_fencing():
    base_ns = time_ns() - 10_000_000_000
    uni1, desc1 = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    uni2, desc2 = _make_universe("NIFTY", "2027-01-07", 20000, 24100.0, 50.0)

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc1])
    state.on_record(_make_opt_record("NIFTY", uni1.contracts[0], base_ns, ltp=100.0))

    runner = _Runner(state, desc1)
    now_ref = [base_ns]
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: now_ref[0])
    adapter.start(uni1)
    new_obs, latest_obs, is_inc = adapter.incremental_sampling_observations()
    assert is_inc and len(latest_obs) == 1
    old_gen = adapter._arrival_generation

    # Clear state -> bumps generation -> adapter detects generation_reset and resyncs
    state.clear()
    state.retain_instruments([d.key for d in desc1])
    now_ref[0] = base_ns + 1_000_000_000
    state.on_record(_make_opt_record("NIFTY", uni1.contracts[0], now_ref[0], ltp=105.0))
    new_obs2, latest_obs2, _ = adapter.incremental_sampling_observations()
    assert adapter._cursor_resets == 1
    assert adapter._arrival_generation > old_gen
    assert latest_obs2[0].ltp == 105.0

    # Expiry rollover -> attach new universe -> old cache cleared
    runner._descriptors = desc2
    state.retain_instruments([d.key for d in desc2])
    now_ref[0] = base_ns + 2_000_000_000
    state.on_record(_make_opt_record("NIFTY", uni2.contracts[0], now_ref[0], ltp=200.0))
    adapter.start(uni2)
    assert adapter._arrival_generation is None
    assert adapter._arrival_seq == 0
    _, latest_obs3, _ = adapter.incremental_sampling_observations()
    assert len(latest_obs3) == 1 and latest_obs3[0].expiry == "2027-01-07"


def test_incremental_cursor_overrun_detection_and_gap_reporting():
    base_ns = time_ns() - 10_000_000_000
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    c0 = uni.contracts[0]

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.OPTION_ARRIVAL_CAPACITY = 5
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", c0, base_ns, ltp=100.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns + 100_000_000_000)
    adapter.start(uni)
    adapter.incremental_sampling_observations()  # establishes seq=1

    # Push 10 more arrivals into capacity-5 ring -> 5 arrivals overrun
    for i in range(1, 11):
        state.on_record(_make_opt_record("NIFTY", c0, base_ns + i * 1_000_000_000, ltp=100.0 + i))

    new_obs, _, _ = adapter.incremental_sampling_observations()
    assert len(new_obs) == 5
    diag = adapter.snapshot()["durable_consumer"]
    assert diag["cursor_overruns"] == 1
    assert diag["live_window_unseen_observations"] == 5


def test_independent_nifty_and_banknifty_cursors_concurrent_samplers():
    base_ns = time_ns() - 10_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    n_uni, n_desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    b_uni, b_desc = _make_universe("BANKNIFTY", "2026-12-31", 20000, 52000.0, 100.0)

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in n_desc + b_desc])
    state.on_record(_make_opt_record("NIFTY", n_uni.contracts[0], base_ns, ltp=100.0))
    state.on_record(_make_opt_record("BANKNIFTY", b_uni.contracts[0], base_ns, ltp=200.0))

    runner = _Runner(state, n_desc + b_desc)
    n_adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns + 5_000_000_000)
    b_adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="BANKNIFTY_MONTHLY", clock_ns=lambda: base_ns + 5_000_000_000)
    n_adapter.start(n_uni)
    b_adapter.start(b_uni)

    n_adapter.incremental_sampling_observations()
    b_adapter.incremental_sampling_observations()
    assert n_adapter._arrival_seq == 1
    assert b_adapter._arrival_seq == 1

    # Advance only BANKNIFTY by 4 ticks; NIFTY cursor must remain untouched
    for i in range(1, 5):
        state.on_record(_make_opt_record("BANKNIFTY", b_uni.contracts[0], base_ns + i * 1_000_000_000, ltp=200.0 + i))

    n_new, _, _ = n_adapter.incremental_sampling_observations()
    b_new, _, _ = b_adapter.incremental_sampling_observations()
    assert len(n_new) == 0 and n_adapter._arrival_seq == 1
    assert len(b_new) == 4 and b_adapter._arrival_seq == 5

    # Run both samplers concurrently
    n_sampler = IVOneSecondSampler(
        quote_source=n_adapter, spot_provider=lambda: SpotSnapshot(24000.0, base_ns + 5_000_000_000),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8), clock_datetime=lambda: fixed_dt,
    )
    b_sampler = IVOneSecondSampler(
        quote_source=b_adapter, spot_provider=lambda: SpotSnapshot(52000.0, base_ns + 5_000_000_000),
        config=ScannerConfig("BANKNIFTY", "MONTHLY", 0.8, -0.8), clock_datetime=lambda: fixed_dt,
    )
    n_sampler.start()
    b_sampler.start()
    sleep(0.3)
    n_sampler.stop()
    b_sampler.stop()
    assert n_sampler.snapshot()["sample_timing"]["over_500ms_count"] == 0
    assert b_sampler.snapshot()["sample_timing"]["over_500ms_count"] == 0


def test_slow_database_writes_do_not_block_live_evaluation_or_signal_notification(tmp_path):
    db_path = tmp_path / "slow.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", uni.contracts[0], base_ns, ltp=100.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni)

    notified = Event()
    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
        on_signal_change=lambda _s: notified.set(),
    )
    sampler._history_loaded = True

    orig_persist = sampler._persist_history
    def slow_persist(samples):
        sleep(0.7)  # Simulate >500ms slow DB write
        return orig_persist(samples)
    sampler._persist_history = slow_persist

    sampler.start()
    try:
        assert notified.wait(timeout=0.4), "Live signal notification was blocked by slow DB write!"
        snap = sampler.snapshot()
        assert snap["sample_timing"]["max_duration_ms"] < 500.0
        # Wait for background persistence to finish draining
        deadline = monotonic() + 3.0
        while sampler.snapshot()["history_persistence_pending_count"] > 0 and monotonic() < deadline:
            sleep(0.05)
        assert sampler.snapshot()["history_persistence_pending_count"] == 0
        assert sampler.snapshot()["history_persisted_count"] == 1
    finally:
        sampler.stop(timeout_seconds=3.0)
        engine.dispose()


def test_crash_durability_spool_isolation_zero_loss_and_backlog_drain(tmp_path):
    db_path = tmp_path / "dest.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    spool = DurableIVSpool(tmp_path / "spool" / "iv_pending.db")
    pipeline = DurableIVHistoryPipeline(spool=spool, session_factory=factory, batch_size=64)

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    c0 = uni.contracts[0]

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni)

    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
    )
    sampler._history_loaded = True
    sampler.configure_durable_history(pipeline)

    # Stage 5 observations into durable spool without starting drain worker (simulating DB outage/crash)
    for i in range(5):
        state.on_record(_make_opt_record("NIFTY", c0, base_ns + i * 1_000_000_000, ltp=100.0 + i))
        status = sampler.sample_once()
        assert status["sample_count"] == 1
        assert status["history_persistence_pending_count"] == 0

    assert spool.pending_count() == 5
    with factory() as db:
        assert db.query(IVOptionObservation).count() == 0

    # Simulate restart recovery: new pipeline instance on same spool drains FIFO to destination
    recovered_pipeline = DurableIVHistoryPipeline(spool=spool, session_factory=factory, batch_size=64)
    recovered_pipeline.start()
    try:
        deadline = monotonic() + 5.0
        while spool.pending_count() > 0 and monotonic() < deadline:
            sleep(0.05)
        assert spool.pending_count() == 0
        with factory() as db:
            rows = db.query(IVOptionObservation).order_by(IVOptionObservation.source_timestamp_ns).all()
            assert [r.source_timestamp_ns for r in rows] == [base_ns + i * 1_000_000_000 for i in range(5)]
    finally:
        assert recovered_pipeline.stop(timeout=5.0)
        engine.dispose()


def test_async_start_stop_drains_pending_history_and_projections_without_loss(tmp_path):
    db_path = tmp_path / "stop_drain.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    c0, c1 = uni.contracts[0], uni.contracts[1]

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", c0, base_ns, ltp=100.0))
    state.on_record(_make_opt_record("NIFTY", c1, base_ns, ltp=105.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni)

    ack_event = Event()
    proj_quotes = (
        OptionQuote("NIFTY", "2026-12-31", c0.strike, c0.option_type, base_ns, 100.0, 99.5, 100.5, 1000, 10, c0.token),
        OptionQuote("NIFTY", "2026-12-31", c1.strike, c1.option_type, base_ns, 105.0, 104.5, 105.5, 1000, 10, c1.token),
    )
    adapter.projection_batch = lambda: (ack_event, proj_quotes)
    adapter.acknowledge_projection = lambda ev: (ev.set() or True)

    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
    )
    sampler._history_loaded = True

    orig_persist = sampler._persist_history
    def delayed_persist(samples):
        sleep(0.25)
        return orig_persist(samples)
    sampler._persist_history = delayed_persist

    sampler.start()
    sleep(0.15)
    # Stop immediately while persistence is still in flight; stop() must drain!
    sampler.stop(timeout_seconds=3.0)
    try:
        assert ack_event.is_set()
        assert sampler.snapshot()["history_persistence_pending_count"] == 0
        with factory() as db:
            assert db.query(IVOptionObservation).count() == 2
    finally:
        engine.dispose()


def test_slow_spool_io_does_not_block_live_sampler_or_signal_notification(tmp_path):
    db_path = tmp_path / "dest_slow_spool.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    spool = DurableIVSpool(tmp_path / "spool" / "slow_spool.db")
    pipeline = DurableIVHistoryPipeline(spool=spool, session_factory=factory, batch_size=64)
    orig_append_batch = spool.append_batch
    def slow_append_batch(entries, **kwargs):
        sleep(0.7)  # Simulate >500ms slow spool fsync/lock
        return orig_append_batch(entries, **kwargs)
    spool.append_batch = slow_append_batch

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", uni.contracts[0], base_ns, ltp=100.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni)

    notified = Event()
    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
        on_signal_change=lambda _s: notified.set(),
    )
    sampler._history_loaded = True
    sampler.configure_durable_history(pipeline)
    pipeline.start()
    sampler.start()
    try:
        assert notified.wait(timeout=0.4), "Live signal notification blocked by slow spool I/O!"
        assert sampler.snapshot()["sample_timing"]["max_duration_ms"] < 500.0
    finally:
        sampler.stop(timeout_seconds=3.0)
        deadline = monotonic() + 5.0
        while spool.pending_count() > 0 and monotonic() < deadline:
            sleep(0.05)
        assert spool.pending_count() == 0
        assert pipeline.stop(timeout=5.0)
        with factory() as db:
            assert db.query(IVOptionObservation).count() == 1
        engine.dispose()


def test_incremental_projection_branch_runs_quote_enricher_and_preserves_native_iv():
    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    c0 = uni.contracts[0]

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", c0, base_ns, ltp=100.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns)
    adapter.start(uni)

    ack_event = Event()
    proj_quote = OptionQuote(
        "NIFTY", "2026-12-31", c0.strike, c0.option_type, base_ns,
        100.0, 99.5, 100.5, 1000, 10, c0.token,
    )
    adapter.projection_batch = lambda: (ack_event, (proj_quote,))

    enricher_calls = [0]
    def enrich(quotes, sampled_at):
        enricher_calls[0] += 1
        return tuple(
            replace(q, broker_iv=0.165, iv_source="ANGEL_ONE", iv_timestamp_ns=sampled_at)
            for q in quotes
        )

    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_ns=lambda: base_ns,
        clock_datetime=lambda: fixed_dt,
        quote_enricher=enrich,
    )
    snap = sampler.sample_once()
    assert enricher_calls[0] == 1
    assert snap["iv_values"][c0.token] == 16.5


def test_abrupt_process_termination_and_restart_durability(tmp_path):
    import subprocess
    import sys

    db_path = tmp_path / "abrupt_dest.db"
    spool_path = tmp_path / "spool" / "abrupt_pending.db"
    ready_file = tmp_path / "ready.flag"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    script = f"""
import sys
from datetime import datetime
from pathlib import Path
from time import sleep, time_ns
from zoneinfo import ZoneInfo
sys.path.insert(0, "backend")
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner.iv_skew_flip.spool_integration import DurableIVHistoryPipeline
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

eng = create_engine("sqlite:///{db_path}")
fac = sessionmaker(bind=eng)
spool = DurableIVSpool("{spool_path}")
pipe = DurableIVHistoryPipeline(spool=spool, session_factory=fac, batch_size=64)
base = time_ns() - 5_000_000_000
dt = datetime(2026, 12, 31, 11, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
class Src:
    _universe = type("U", (), {{"expiry": "2026-12-31"}})()
    def latest_quotes(self):
        return (OptionQuote("NIFTY", "2026-12-31", 24000.0, "CE", base, 100.0, 99.5, 100.5, 1000, 10, "10000"),)
sampler = IVOneSecondSampler(
    quote_source=Src(), spot_provider=lambda: SpotSnapshot(24000.0, base),
    config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
    clock_datetime=lambda: dt, history_session_factory=fac,
)
sampler._history_loaded = True
sampler.configure_durable_history(pipe)
# Stage 3 ticks directly into spool without starting drain worker, then signal ready for SIGKILL
for i in range(3):
    sampler.quote_source.latest_quotes = lambda idx=i: (
        OptionQuote("NIFTY", "2026-12-31", 24000.0, "CE", base + idx * 1_000_000_000, 100.0 + idx, 99.5, 100.5, 1000, 10, "10000"),
    )
    sampler.sample_once()
Path("{ready_file}").write_text("READY")
sleep(30)
"""
    proc = subprocess.Popen([sys.executable, "-c", script])
    try:
        deadline = monotonic() + 10.0
        while not ready_file.exists() and monotonic() < deadline:
            sleep(0.05)
        assert ready_file.exists()
        proc.kill()  # Abrupt SIGKILL!
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()

    # Restart recovery in new pipeline instance
    recovered_spool = DurableIVSpool(spool_path)
    assert recovered_spool.pending_count() == 3
    recovered_pipe = DurableIVHistoryPipeline(spool=recovered_spool, session_factory=factory, batch_size=64)
    recovered_pipe.start()
    try:
        deadline = monotonic() + 5.0
        while recovered_spool.pending_count() > 0 and monotonic() < deadline:
            sleep(0.05)
        assert recovered_spool.pending_count() == 0
        with factory() as db:
            rows = db.query(IVOptionObservation).order_by(IVOptionObservation.source_timestamp_ns).all()
            assert len(rows) == 3
            assert [r.ltp for r in rows] == [100.0, 101.0, 102.0]
    finally:
        assert recovered_pipe.stop(timeout=5.0)
        engine.dispose()


def test_signal_output_parity_incremental_vs_full_history():
    from app.scanner.iv_skew_flip.engine import evaluate_skew

    base_ns = time_ns() - 10_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    for c in uni.contracts:
        state.on_record(_make_opt_record("NIFTY", c, base_ns, ltp=120.0, oi=2000))

    runner = _Runner(state, desc)
    inc_adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns + 1_000_000_000)
    full_adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY", clock_ns=lambda: base_ns + 1_000_000_000)
    inc_adapter.start(uni)
    full_adapter.start(uni)
    full_adapter.incremental_sampling_observations = lambda: (full_adapter.sampling_observations(), (), False)

    def enrich(quotes, sampled_at):
        out = []
        for q in quotes:
            iv_val = 0.22 if q.option_type == "PE" else 0.14
            out.append(replace(q, broker_iv=iv_val, iv_source="ANGEL_ONE", iv_timestamp_ns=sampled_at))
        return tuple(out)

    now_ref = [base_ns + 1_000_000_000]
    cfg = ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8)
    inc_sampler = IVOneSecondSampler(
        quote_source=inc_adapter, spot_provider=lambda: SpotSnapshot(24000.0, now_ref[0]),
        config=cfg, clock_ns=lambda: now_ref[0], clock_datetime=lambda: fixed_dt, quote_enricher=enrich,
    )
    full_sampler = IVOneSecondSampler(
        quote_source=full_adapter, spot_provider=lambda: SpotSnapshot(24000.0, now_ref[0]),
        config=cfg, clock_ns=lambda: now_ref[0], clock_datetime=lambda: fixed_dt, quote_enricher=enrich,
    )

    inc_samples = inc_sampler.sample_once()["live_samples"]
    full_samples = full_sampler.sample_once()["live_samples"]

    def to_quotes(samples):
        return tuple(
            OptionQuote(
                underlying=s.underlying, expiry=s.expiry, strike=s.strike,
                option_type=s.option_type, timestamp_ns=s.source_timestamp_ns,
                ltp=s.ltp, bid=s.bid, ask=s.ask, oi=s.oi, volume=s.volume,
                token=s.token, oi_timestamp_ns=s.oi_timestamp_ns,
                broker_iv=(s.iv / 100.0) if s.iv is not None else None,
                iv_source=s.iv_source, iv_timestamp_ns=s.iv_timestamp_ns,
            )
            for s in samples
        )

    inc_sig = evaluate_skew(quotes=to_quotes(inc_samples), spot=24000.0, now=fixed_dt, now_ns=now_ref[0], config=cfg)
    full_sig = evaluate_skew(quotes=to_quotes(full_samples), spot=24000.0, now=fixed_dt, now_ns=now_ref[0], config=cfg)
    assert inc_sig == full_sig
    assert inc_sig.status == "SIGNAL"
    assert inc_sig.direction in {"BULLISH", "BEARISH"}


def test_shutdown_retains_ownership_on_failed_write_and_drains_on_retry(tmp_path):
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    db_path = tmp_path / "shutdown_fail.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", uni.contracts[0], base_ns, ltp=100.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni)

    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
    )
    sampler._history_loaded = True
    orig_persist = sampler._persist_history
    fail_writes = [True]

    def flaky_persist(samples):
        if fail_writes[0]:
            raise RuntimeError("SIMULATED_DB_OUTAGE")
        return orig_persist(samples)

    sampler._persist_history = flaky_persist

    class _FakeSpot:
        def stop(self):
            pass
        def snapshot(self):
            return {"status": "LIVE", "spot": {}}

    class _FakeFuture:
        def stop(self):
            pass

    class _FakeMaster:
        def refresh(self, **_kwargs):
            return ()

    attachment_stopped = [False]
    class _FakeAttachment:
        def stop(self):
            attachment_stopped[0] = True
            return True

    runtime = IVSkewFlipRuntime(
        instrument_master=_FakeMaster(),
        spot_feed=_FakeSpot(),
        clock_datetime=lambda: fixed_dt,
    )
    runtime._started = True
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._option_feeds["NIFTY_WEEKLY"] = adapter
    runtime._durable_iv_attachments["NIFTY_WEEKLY"] = _FakeAttachment()

    sampler.start()
    sleep(0.15)

    # First stop fails to drain -> must retain sampler, attachment, and feed!
    snap1 = runtime.stop()
    try:
        assert snap1["status"] == "STOPPING"
        assert "IV_PERSISTENCE_STOP_DRAIN_FAILED" in runtime._last_error["CLEANUP"]
        assert "NIFTY_WEEKLY" in runtime._samplers
        assert "NIFTY_WEEKLY" in runtime._durable_iv_attachments
        assert adapter._started is True
        assert attachment_stopped[0] is False

        # Recover DB and retry stop -> drains cleanly and releases ownership
        fail_writes[0] = False
        snap2 = runtime.stop()
        assert snap2["status"] == "STOPPED"
        assert not runtime._samplers
        assert not runtime._durable_iv_attachments
        assert adapter._started is False
        assert attachment_stopped[0] is True
        with factory() as db:
            assert db.query(IVOptionObservation).count() == 1
    finally:
        engine.dispose()


def test_shutdown_retains_ownership_on_persistence_writer_timeout(tmp_path):
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    db_path = tmp_path / "writer_timeout.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni, desc = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc])
    state.on_record(_make_opt_record("NIFTY", uni.contracts[0], base_ns, ltp=100.0))

    runner = _Runner(state, desc)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni)

    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
    )
    sampler._history_loaded = True
    orig_stop = sampler.stop
    sampler.stop = lambda: orig_stop(timeout_seconds=0.1)

    entered_write = Event()
    release_write = Event()
    orig_persist = sampler._persist_history

    def blocked_persist(samples):
        entered_write.set()
        release_write.wait(timeout=5.0)
        return orig_persist(samples)

    sampler._persist_history = blocked_persist

    class _FakeSpot:
        def stop(self):
            pass
        def snapshot(self):
            return {"status": "LIVE", "spot": {}}

    class _FakeFuture:
        def stop(self):
            pass

    class _FakeMaster:
        def refresh(self, **_kwargs):
            return ()

    runtime = IVSkewFlipRuntime(
        instrument_master=_FakeMaster(),
        spot_feed=_FakeSpot(),
        clock_datetime=lambda: fixed_dt,
    )
    runtime._started = True
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._option_feeds["NIFTY_WEEKLY"] = adapter

    sampler.start()
    try:
        assert entered_write.wait(timeout=2.0)
        snap1 = runtime.stop()
        assert snap1["status"] == "STOPPING"
        assert "IV_PERSISTENCE_WORKER_STOP_TIMEOUT" in runtime._last_error["CLEANUP"]
        assert "NIFTY_WEEKLY" in runtime._samplers
        assert adapter._started is True

        release_write.set()
        deadline = monotonic() + 3.0
        while sampler._persistence_thread is not None and sampler._persistence_thread.is_alive() and monotonic() < deadline:
            sleep(0.05)

        snap2 = runtime.stop()
        assert snap2["status"] == "STOPPED"
        assert not runtime._samplers
        assert adapter._started is False
        with factory() as db:
            assert db.query(IVOptionObservation).count() == 1
    finally:
        release_write.set()
        engine.dispose()


def test_expiry_rollover_aborts_safely_while_persistence_active_and_retries(tmp_path):
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    db_path = tmp_path / "rollover_guard.db"
    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    base_ns = time_ns() - 5_000_000_000
    fixed_dt = datetime(2026, 12, 31, 11, 0, tzinfo=IST)
    uni1, desc1 = _make_universe("NIFTY", "2026-12-31", 10000, 24000.0, 50.0)
    uni2, desc2 = _make_universe("NIFTY", "2027-01-07", 20000, 24100.0, 50.0)

    state = SharedIndexMarketDataState(publish_shared_cache=False)
    state.retain_instruments([d.key for d in desc1])
    state.on_record(_make_opt_record("NIFTY", uni1.contracts[0], base_ns, ltp=100.0))

    runner = _Runner(state, desc1)
    adapter = IVSharedRunnerOptionFeedAdapter(shared_runner=runner, stream_id="NIFTY_WEEKLY")
    adapter.start(uni1)

    sampler = IVOneSecondSampler(
        quote_source=adapter,
        spot_provider=lambda: SpotSnapshot(24000.0, base_ns),
        config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
        clock_datetime=lambda: fixed_dt,
        history_session_factory=factory,
    )
    sampler._history_loaded = True
    orig_persist = sampler._persist_history
    fail_writes = [True]

    def flaky_persist(samples):
        if fail_writes[0]:
            raise RuntimeError("ROLLOVER_DB_LOCKED")
        return orig_persist(samples)

    sampler._persist_history = flaky_persist

    attachment_stopped = [False]
    class _FakeAttachment:
        def start(self):
            pass
        def stop(self):
            attachment_stopped[0] = True
            return True

    class _FakeSpot:
        def stop(self):
            pass
        def snapshot(self):
            return {"status": "LIVE", "spot": {}}

    class _FakeFuture:
        def stop(self):
            pass

    class _FakeMaster:
        def refresh(self, **_kwargs):
            return ()

    runtime = IVSkewFlipRuntime(
        instrument_master=_FakeMaster(),
        spot_feed=_FakeSpot(),
        shared_runner=runner,
        clock_datetime=lambda: fixed_dt,
    )
    runtime._started = True
    runtime._rows_by_stream["NIFTY_WEEKLY"] = ()
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._option_feeds["NIFTY_WEEKLY"] = adapter
    runtime._universe_tokens["NIFTY_WEEKLY"] = uni1.tokens
    runtime._durable_iv_attachments["NIFTY_WEEKLY"] = _FakeAttachment()

    sampler.start()
    sleep(0.15)

    # Attempt rollover to uni2 while persistence fails -> must abort without retiring sampler or stopping attachment!
    runner._descriptors = desc2
    state.retain_instruments([d.key for d in desc2])
    cfg = ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8)
    runtime._refresh_stream("NIFTY_WEEKLY", cfg, SpotSnapshot(24100.0, base_ns), fixed_dt)
    try:
        assert runtime._last_error["NIFTY_WEEKLY"] == "IV_PERSISTENCE_STOP_DRAIN_FAILED"
        assert runtime._samplers["NIFTY_WEEKLY"] is sampler
        assert "NIFTY_WEEKLY" not in runtime._retired_sampler_handover
        assert "NIFTY_WEEKLY" in runtime._durable_iv_attachments
        assert attachment_stopped[0] is False

        # Recover DB and retry rollover -> drains old sampler, stops old attachment, attaches uni2
        fail_writes[0] = False
        runtime._refresh_stream("NIFTY_WEEKLY", cfg, SpotSnapshot(24100.0, base_ns), fixed_dt)
        assert attachment_stopped[0] is True
        assert runtime._samplers["NIFTY_WEEKLY"] is not sampler
        assert "NIFTY_WEEKLY" not in runtime._last_error
        with factory() as db:
            assert db.query(IVOptionObservation).count() == 1
    finally:
        for s in list(runtime._samplers.values()):
            s.stop(timeout_seconds=3.0)
        engine.dispose()


def test_async_sampler_start_paused_persistence_sigkill_before_staging_recovers_from_durable_source(tmp_path):
    import subprocess
    import sys

    db_path = tmp_path / "async_crash_dest.db"
    spool_path = tmp_path / "spool" / "async_crash_spool.db"
    journal_path = tmp_path / "durable_source_journal.db"
    paused_flag = tmp_path / "paused_before_stage.flag"

    engine = create_engine(f"sqlite:///{db_path}")
    IVOptionObservation.__table__.create(engine)
    IVSpotObservation.__table__.create(engine)
    factory = sessionmaker(bind=engine)

    # Durable source journal (simulating SharedIndexMarketDataRunner's durable journal)
    # where projection ACK only occurs after durable spool staging.
    import sqlite3
    jdb = sqlite3.connect(journal_path)
    jdb.execute("CREATE TABLE journal (seq INTEGER PRIMARY KEY AUTOINCREMENT, token TEXT, strike REAL, option_type TEXT, ts INTEGER, ltp REAL, acked INTEGER DEFAULT 0)")
    base_ns = time_ns() - 5_000_000_000
    for i in range(4):
        jdb.execute(
            "INSERT INTO journal(token, strike, option_type, ts, ltp, acked) VALUES (?, ?, ?, ?, ?, 0)",
            ("10000", 24000.0, "CE", base_ns + i * 1_000_000_000, 110.0 + i),
        )
    jdb.commit()
    jdb.close()

    script = f"""
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from threading import Event
from time import sleep
from zoneinfo import ZoneInfo
sys.path.insert(0, "backend")
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.engine import OptionQuote, ScannerConfig
from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler, SpotSnapshot
from app.scanner.iv_skew_flip.spool_integration import DurableIVHistoryPipeline

eng = create_engine("sqlite:///{db_path}")
fac = sessionmaker(bind=eng)
spool = DurableIVSpool("{spool_path}")
pipe = DurableIVHistoryPipeline(spool=spool, session_factory=fac, batch_size=64)

class DurableProjectionSource:
    _universe = type("U", (), {{"expiry": "2026-12-31"}})()
    def __init__(self):
        self.ev = Event()
    def latest_quotes(self):
        with sqlite3.connect("{journal_path}") as c:
            rows = c.execute("SELECT token, strike, option_type, ts, ltp FROM journal WHERE acked=0 ORDER BY seq").fetchall()
        return tuple(
            OptionQuote("NIFTY", "2026-12-31", r[1], r[2], r[3], r[4], r[4] - 0.5, r[4] + 0.5, 1000, 10, r[0])
            for r in rows
        )
    def projection_batch(self):
        q = self.latest_quotes()
        return (self.ev, q) if q else None
    def acknowledge_projection(self, ev):
        with sqlite3.connect("{journal_path}") as c:
            c.execute("UPDATE journal SET acked=1")
            c.commit()
        ev.set()
        return True

src = DurableProjectionSource()
dt = datetime(2026, 12, 31, 11, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
live_ready = Event()
sampler = IVOneSecondSampler(
    quote_source=src,
    spot_provider=lambda: SpotSnapshot(24000.0, {base_ns} + 5_000_000_000),
    config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
    clock_datetime=lambda: dt,
    history_session_factory=fac,
    on_signal_change=lambda _s: live_ready.set(),
)
sampler._history_loaded = True
sampler.configure_durable_history(pipe)

# Pause persistence BEFORE durable spool staging!
def paused_stage(samples, acknowledge_source):
    Path("{paused_flag}").write_text("PAUSED_BEFORE_STAGING")
    Event().wait(30.0)

sampler._stage_durable_history = paused_stage
sampler.start()
assert live_ready.wait(timeout=2.0)
sleep(30.0)
"""
    proc = subprocess.Popen([sys.executable, "-c", script])
    try:
        deadline = monotonic() + 10.0
        while not paused_flag.exists() and monotonic() < deadline:
            sleep(0.05)
        assert paused_flag.exists(), "Persistence worker never reached paused pre-staging gate"
        # SIGKILL while sampler.start() is active and persistence is paused BEFORE durable staging!
        proc.kill()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()

    # Verify nothing reached spool yet, AND durable source still holds all 4 unacknowledged rows
    recovered_spool = DurableIVSpool(spool_path)
    assert recovered_spool.pending_count() == 0

    # Restart recovery: replay unacknowledged observations from durable source through spool -> destination DB
    recovered_pipe = DurableIVHistoryPipeline(spool=recovered_spool, session_factory=factory, batch_size=64)
    recovered_pipe.start()
    try:
        with sqlite3.connect(journal_path) as c:
            unacked = c.execute("SELECT token, strike, option_type, ts, ltp FROM journal WHERE acked=0 ORDER BY seq").fetchall()
        assert len(unacked) == 4
        recovered_quotes = tuple(
            OptionQuote("NIFTY", "2026-12-31", r[1], r[2], r[3], r[4], r[4] - 0.5, r[4] + 0.5, 1000, 10, r[0])
            for r in unacked
        )
        ack_ev = Event()
        class _ReplaySource:
            _universe = type("U", (), {"expiry": "2026-12-31"})()
            def latest_quotes(self):
                return recovered_quotes
            def projection_batch(self):
                return (ack_ev, recovered_quotes)
            def acknowledge_projection(self, ev):
                with sqlite3.connect(journal_path) as c:
                    c.execute("UPDATE journal SET acked=1")
                    c.commit()
                ev.set()
                return True

        recovered_sampler = IVOneSecondSampler(
            quote_source=_ReplaySource(),
            spot_provider=lambda: SpotSnapshot(24000.0, base_ns + 5_000_000_000),
            config=ScannerConfig("NIFTY", "WEEKLY", 0.8, -0.8),
            clock_datetime=lambda: datetime(2026, 12, 31, 11, 0, tzinfo=IST),
            history_session_factory=factory,
        )
        recovered_sampler._history_loaded = True
        recovered_sampler.configure_durable_history(recovered_pipe)
        recovered_sampler.start()
        try:
            deadline = monotonic() + 5.0
            while not ack_ev.is_set() and monotonic() < deadline:
                sleep(0.05)
            assert ack_ev.is_set()
        finally:
            recovered_sampler.stop(timeout_seconds=3.0)

        deadline = monotonic() + 5.0
        while recovered_spool.pending_count() > 0 and monotonic() < deadline:
            sleep(0.05)
        assert recovered_spool.pending_count() == 0
        with factory() as db:
            rows = db.query(IVOptionObservation).order_by(IVOptionObservation.source_timestamp_ns).all()
            assert len(rows) == 4
            assert [r.ltp for r in rows] == [110.0, 111.0, 112.0, 113.0]
    finally:
        assert recovered_pipe.stop(timeout=5.0)
        engine.dispose()


