from datetime import datetime, timedelta
from pathlib import Path

import pytest
from zoneinfo import ZoneInfo

from app.scanner.iv_skew_flip.runtime import CHAIN_CONFIGS
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime, _universe_selection_date
from app.scanner.iv_skew_flip.sampler import SpotSnapshot


IST = ZoneInfo("Asia/Kolkata")


class FakeSpotFeed:
    def __init__(self):
        self.prices = {
            "NIFTY": SpotSnapshot(100.0, 10_000_000_000),
            "BANKNIFTY": SpotSnapshot(200.0, 10_000_000_000),
        }
        self.last_prices = dict(self.prices)

    def spot_snapshot(self, symbol):
        return self.prices.get(symbol)

    def last_spot_snapshot(self, symbol):
        return self.last_prices.get(symbol)

    def snapshot(self):
        return {"status": "LIVE", "spot": {k: v.price for k, v in self.prices.items()}}

    def stop(self):
        pass


class FakeOptionFeed:
    def __init__(self, symbol):
        self.symbol = symbol
        self.universe = None
        self.started = False
        self.start_calls = 0

    def start(self, universe):
        self.start_calls += 1
        self.universe = universe
        self.started = True
        return {"consumer": f"iv-skew-flip-{self.symbol.lower()}"}

    def snapshot(self):
        return {"status": "LIVE" if self.started else "STOPPED"}

    def resolved_universe(self):
        return self.universe

    def stop(self):
        self.started = False


class FakeSampler:
    def __init__(self, **kwargs):
        self.quote_source = kwargs["quote_source"]
        self.spot_provider = kwargs["spot_provider"]
        self.started = False

    def start(self):
        self.started = True

    def stop(self):
        self.started = False

    def inherit_history(self, previous, universe):
        self.inherited_from = previous
        self.inherited_universe = universe
        return 0

    def snapshot(self):
        spot = self.spot_provider()
        return {"status": "LIVE" if self.started and spot else "WAITING"}


class FakeMaster:
    def __init__(self, rows):
        self.instruments = rows

    def download(self):
        return self.instruments

    def resolve_index_instrument(self, symbol, exchange):
        return {"token": "99926000" if symbol == "NIFTY" else "99926009", "symbol": symbol}


def make_rows(symbol, expiry, base, step):
    rows = []
    for strike in [base + step * i for i in range(-10, 11)]:
        for side in ("CE", "PE"):
            rows.append({
                "exch_seg": "NFO",
                "instrumenttype": "OPTIDX",
                "name": symbol,
                "expiry": expiry,
                "symbol": f"{symbol}{expiry}{int(strike)}{side}",
                "token": f"{symbol}-{expiry}-{int(strike)}-{side}",
                "lotsize": "25",
                "strike": str(int(strike * 100)),
            })
    return rows




def test_broker_snapshot_context_resolves_each_active_underlying_independently():
    now = datetime(2026, 11, 25, 10, 0, tzinfo=IST)
    rows = (
        # A single NIFTY expiry in a month is classified as monthly. Include
        # the next weekly and month-end contracts so the weekly stream resolves.
        make_rows("NIFTY", "03DEC2026", 100, 10)
        + make_rows("NIFTY", "31DEC2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 200, 100)
    )
    spot = FakeSpotFeed()
    # This fixture's BANKNIFTY ladder starts at 100 because negative strikes
    # are invalid; place spot near the middle so ATM +/- 5 is representable.
    spot.prices["BANKNIFTY"] = SpotSnapshot(700.0, 10_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    created = {}

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        option_feed_factory=lambda stream_id: created.setdefault(
            stream_id, FakeOptionFeed(stream_id)
        ),
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }
    runtime.refresh_once()

    nifty_universe, nifty_spot = runtime.broker_snapshot_context("NIFTY_WEEKLY")
    assert "BANKNIFTY_MONTHLY" in runtime._option_feeds, (
        f"BANKNIFTY Monthly feed did not initialize: {runtime._last_error!r}"
    )
    bank_universe, bank_spot = runtime.broker_snapshot_context("BANKNIFTY_MONTHLY")

    assert nifty_universe.underlying == "NIFTY"
    assert nifty_universe.expiry == "2026-12-03"
    assert bank_universe.underlying == "BANKNIFTY"
    assert len(nifty_universe.contracts) == 26
    assert len(bank_universe.contracts) == 22
    assert nifty_spot is spot.last_spot_snapshot("NIFTY")
    assert bank_spot is spot.last_spot_snapshot("BANKNIFTY")

    try:
        runtime.broker_snapshot_context("NIFTY_MONTHLY")
    except RuntimeError as exc:
        assert "not initialized" in str(exc)
    else:
        raise AssertionError("disabled NIFTY Monthly must not expose a broker snapshot universe")

    runtime.stop()


def test_runtime_rebuilds_only_changed_strike_universe(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 900, 100)
    )
    spot = FakeSpotFeed()
    spot.prices["BANKNIFTY"] = SpotSnapshot(900.0, 10_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    created = {}

    def factory(symbol):
        created[symbol] = FakeOptionFeed(symbol)
        return created[symbol]

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        option_feed_factory=factory,
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    first = runtime.refresh_once()
    assert first["enabled_streams"] == ["NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"]
    assert first["option_chains"]["NIFTY_WEEKLY"]["enabled"] is True
    assert first["option_chains"]["NIFTY_WEEKLY"]["universe_tokens"] == 26
    assert first["option_chains"]["NIFTY_MONTHLY"]["enabled"] is False
    assert first["option_chains"]["NIFTY_MONTHLY"]["option_feed"]["status"] == "DISABLED_BY_SCOPE"
    assert first["option_chains"]["BANKNIFTY_MONTHLY"]["enabled"] is True
    assert first["option_chains"]["BANKNIFTY_MONTHLY"]["universe_tokens"] == 22
    assert first["indices"]["BANKNIFTY"]["universe_tokens"] == 22
    assert set(created) == {"NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"}
    assert created["BANKNIFTY_MONTHLY"].universe.expiry == "2026-11-26"
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-12"

    weekly_universe = created["NIFTY_WEEKLY"].universe
    runtime.refresh_once()
    assert created["NIFTY_WEEKLY"].universe is weekly_universe

    previous_sampler = runtime._samplers["NIFTY_WEEKLY"]
    spot.prices["NIFTY"] = SpotSnapshot(140.0, 11_000_000_000)
    runtime.refresh_once()
    assert created["NIFTY_WEEKLY"].universe.strikes[6] == 140.0
    assert runtime._samplers["NIFTY_WEEKLY"].inherited_from is previous_sampler

    # BANKNIFTY ATM movement independently rotates its eleven-strike window;
    # NIFTY's already-resolved weekly universe must remain unchanged.
    weekly_after_move = created["NIFTY_WEEKLY"].universe
    previous_bank_sampler = runtime._samplers["BANKNIFTY_MONTHLY"]
    spot.prices["BANKNIFTY"] = SpotSnapshot(1000.0, 12_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    runtime.refresh_once()
    assert created["BANKNIFTY_MONTHLY"].universe.atm_strike == 1000.0
    assert len(created["BANKNIFTY_MONTHLY"].universe.contracts) == 22
    assert len(created["BANKNIFTY_MONTHLY"].universe.strikes) == 11
    assert created["BANKNIFTY_MONTHLY"].universe.strikes == tuple(
        1000.0 + offset * 100.0 for offset in range(-5, 6)
    )
    assert runtime._samplers["BANKNIFTY_MONTHLY"].inherited_from is previous_bank_sampler
    assert created["NIFTY_WEEKLY"].universe is weekly_after_move
    runtime.stop()


def test_runtime_waits_for_fresh_spot_before_option_subscriptions(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = make_rows("NIFTY", "12NOV2026", 100, 10) + make_rows("BANKNIFTY", "26NOV2026", 200, 100)
    spot = FakeSpotFeed()
    spot.prices = {}
    spot.last_prices = {}
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows), spot_feed=spot,
        option_feed_factory=lambda symbol: FakeOptionFeed(symbol),
        clock_ns=lambda: 10_000_000_000, clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }
    result = runtime.refresh_once()
    assert result["indices"]["NIFTY"]["universe_tokens"] == 0
    assert result["indices"]["BANKNIFTY"]["option_feed"]["status"] == "WAITING_FOR_SPOT"
    assert "WAITING_FOR_SPOT" in result["option_chains"]["NIFTY_WEEKLY"]["error"]
    assert result["option_chains"]["NIFTY_MONTHLY"]["enabled"] is False
    assert result["option_chains"]["BANKNIFTY_MONTHLY"]["enabled"] is True
    assert all(not feed.started for feed in runtime._option_feeds.values())


def test_runtime_rejects_naive_clock():
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0),
    )
    try:
        runtime.refresh_once()
    except ValueError as exc:
        assert "timezone-aware" in str(exc)
    else:
        raise AssertionError("naive runtime clock must be rejected")



def test_runtime_signal_evaluation_is_rate_limited_to_one_minute():
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_ns=lambda: 1_000_000_000,
        clock_datetime=lambda: now,
    )
    evaluated = []
    runtime._evaluate_symbol = lambda stream_id, config, when, stamp: (evaluated.append((stream_id, stamp)) or True)

    runtime._maybe_evaluate(now, 10_000_000_000)
    runtime._maybe_evaluate(now, 69_000_000_000)
    assert len(evaluated) == 2
    assert {item[0] for item in evaluated} == {"NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"}

    runtime._maybe_evaluate(now, 70_000_000_000)
    assert len(evaluated) == 4
    assert {stream_id for stream_id, _ in evaluated} == {"NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"}


def test_runtime_clears_signal_state_when_spot_or_option_feed_is_unavailable():
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    spot = FakeSpotFeed()
    spot.prices = {}
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=spot,
        clock_ns=lambda: 20_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._signals["NIFTY_WEEKLY"] = {
        "confluence": {"direction": "BULLISH", "status": "SIGNAL"},
        "signals_allowed": True,
    }

    assert runtime._evaluate_symbol("NIFTY_WEEKLY", CHAIN_CONFIGS[0][1], now, 20_000_000_000) is True
    result = runtime.snapshot()["signals"]["NIFTY_WEEKLY"]
    assert result["signals_allowed"] is False
    assert result["confluence"]["status"] == "WAITING"
    assert result["confluence"]["direction"] is None
    assert all(item["status"] == "WAITING" for item in result["strategies"])


def test_runtime_refresh_worker_retries_after_transient_refresh_error(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    class StopAfterTwoWaits:
        def __init__(self):
            self.waits = 0

        def is_set(self):
            return False

        def wait(self, timeout):
            self.waits += 1
            return self.waits >= 2

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    runtime._stop = StopAfterTwoWaits()
    calls = []

    def refresh():
        calls.append(True)
        if len(calls) == 1:
            raise RuntimeError("temporary shared feed failure")
        return {}

    runtime.refresh_once = refresh
    monkeypatch.setattr(runtime_module, "monotonic", lambda: 0.0)
    runtime._run()

    assert len(calls) == 2
    assert "RUNTIME" not in runtime._last_error


def test_runtime_rejects_direct_feed_manager_injection():
    class Manager:
        def close(self):
            raise AssertionError("IV runtime must never close a direct manager")

    with pytest.raises(ValueError, match="SharedIndexMarketDataRunner"):
        IVSkewFlipRuntime(
            instrument_master=FakeMaster([]),
            spot_feed=FakeSpotFeed(),
            feed_manager=Manager(),
            close_feed_manager=False,
            clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
        )


def test_runtime_stop_preserves_worker_reference_while_telegram_thread_is_alive():
    class StillAliveThread:
        def is_alive(self):
            return True

        def join(self, timeout=None):
            return None

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    telegram_thread = StillAliveThread()
    runtime._telegram_thread = telegram_thread
    stopped_spot = []
    runtime.spot_feed.stop = lambda: stopped_spot.append(True)

    pending = runtime.stop()

    assert pending["status"] == "STOPPING"
    assert runtime._stopping is True
    assert runtime._telegram_thread is telegram_thread
    assert stopped_spot == []


def test_runtime_stop_preserves_resources_while_refresh_worker_is_alive():
    class DelayedWorker:
        def __init__(self):
            self.alive = True
            self.joined = False

        def is_alive(self):
            return self.alive

        def join(self, timeout=None):
            self.joined = True

    class TrackedFeed(FakeSpotFeed):
        def __init__(self):
            super().__init__()
            self.stopped = False

        def stop(self):
            self.stopped = True

    spot = TrackedFeed()
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=spot,
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    worker = DelayedWorker()
    runtime._started = True
    runtime._thread = worker

    pending = runtime.stop()
    assert pending["status"] == "STOPPING"
    assert runtime._started is True
    assert runtime._thread is worker
    assert spot.stopped is False

    worker.alive = False
    stopped = runtime.stop()
    assert stopped["status"] == "STOPPED"
    assert runtime._started is False
    assert runtime._thread is None
    assert spot.stopped is True

def test_runtime_stop_attempts_every_resource_and_retries_failed_cleanup():
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: now,
    )
    calls = {"sampler": 0, "option": 0, "spot": 0, "equity": 0}

    class StopResource:
        def __init__(self, key, fail_first=False):
            self.key = key
            self.fail_first = fail_first

        def stop(self):
            calls[self.key] += 1
            if self.fail_first and calls[self.key] == 1:
                raise RuntimeError("temporary shutdown failure")

        def snapshot(self):
            return {"status": "STOPPED"}

    class StopSpotFeed(FakeSpotFeed):
        def stop(self):
            calls["spot"] += 1
            if calls["spot"] == 1:
                raise RuntimeError("temporary spot shutdown failure")

    runtime._started = True
    runtime._samplers = {"NIFTY_WEEKLY": StopResource("sampler")}
    runtime._option_feeds = {"NIFTY_WEEKLY": StopResource("option")}
    runtime.spot_feed = StopSpotFeed()
    runtime._equity_feed = StopResource("equity", fail_first=True)

    first = runtime.stop()
    assert first["status"] == "STOPPING"
    assert "spot_feed" in first["cleanup_errors"]
    assert "equity_feed" in first["cleanup_errors"]
    assert calls == {"sampler": 1, "option": 1, "spot": 1, "equity": 1}
    # References remain available, and all independent resources were tried.
    assert runtime._started is True
    assert runtime._samplers
    assert runtime._option_feeds

    second = runtime.stop()
    assert second["status"] == "STOPPED"
    assert second["cleanup_errors"] is None
    assert calls == {"sampler": 2, "option": 2, "spot": 2, "equity": 2}
    assert runtime._samplers == {}
    assert runtime._option_feeds == {}
    assert runtime._equity_feed is None


def test_runtime_start_retains_partially_registered_spot_feed_when_rollback_fails(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    rows = (
        make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 200, 10)
    )

    class PartiallyFailingSpotFeed(FakeSpotFeed):
        def __init__(self):
            super().__init__()
            self.start_calls = 0
            self.stop_calls = 0

        def start(self, master, symbols):
            self.start_calls += 1
            raise RuntimeError("spot subscription partially registered")

        def stop(self):
            self.stop_calls += 1
            if self.stop_calls == 1:
                raise RuntimeError("temporary spot rollback failure")

    spot = PartiallyFailingSpotFeed()
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )

    try:
        runtime.start(instruments=rows)
    except RuntimeError as exc:
        assert "cleanup is pending" in str(exc)
    else:
        raise AssertionError("partially failed spot startup must be rejected")

    assert spot.start_calls == 1
    assert spot.stop_calls == 1
    assert runtime.snapshot()["status"] == "STOPPING"

    stopped = runtime.stop()
    assert stopped["status"] == "STOPPED"
    assert spot.stop_calls == 2


def test_runtime_retains_option_feed_when_sampler_start_fails(monkeypatch):
    import pytest
    import app.scanner.iv_skew_flip.runtime as runtime_module

    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 200, 10)
    )
    created = {}

    class TrackedFeed(FakeOptionFeed):
        def __init__(self, symbol):
            super().__init__(symbol)
            self.stop_calls = 0

        def stop(self):
            self.stop_calls += 1
            super().stop()

    class FailingSampler(FakeSampler):
        def start(self):
            raise RuntimeError("sampler thread failed to start")

    def factory(symbol):
        created[symbol] = TrackedFeed(symbol)
        return created[symbol]

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FailingSampler)
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=FakeSpotFeed(),
        option_feed_factory=factory,
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    runtime.refresh_once()
    feed = created["NIFTY_WEEKLY"]
    assert feed.started is True
    assert runtime._option_feeds["NIFTY_WEEKLY"] is feed
    assert "NIFTY_WEEKLY" in runtime.snapshot()["option_chains"]
    stopped = runtime.stop()
    assert stopped["status"] == "STOPPED"
    assert feed.started is False
    assert feed.stop_calls >= 1


def test_sampler_start_retry_does_not_resubscribe_unchanged_option_universe(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 200, 10)
    )
    created = {}
    attempts = {"count": 0}

    class RecoveringSampler(FakeSampler):
        def start(self):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("temporary sampler startup failure")
            self.started = True

    def factory(symbol):
        created[symbol] = FakeOptionFeed(symbol)
        return created[symbol]

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", RecoveringSampler)
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=FakeSpotFeed(),
        option_feed_factory=factory,
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    runtime.refresh_once()
    feed = created["NIFTY_WEEKLY"]
    assert feed.start_calls == 1
    assert "NIFTY_WEEKLY" in runtime._last_error

    runtime.refresh_once()
    assert feed.start_calls == 1
    assert runtime._samplers["NIFTY_WEEKLY"].started is True
    assert "NIFTY_WEEKLY" not in runtime._last_error


def test_detached_banknifty_reattaches_with_unchanged_committed_tokens(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 900, 100)
    )
    spot = FakeSpotFeed()
    spot.prices["BANKNIFTY"] = SpotSnapshot(900.0, 10_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    feeds = {}

    class RotationFeed(FakeOptionFeed):
        reject_next_attach = False

        def start(self, universe):
            if self.reject_next_attach:
                self.reject_next_attach = False
                self.start_calls += 1
                # Production shared adapter clears its previous attachment
                # before validating a changed owner roster.
                self.universe = None
                self.started = False
                raise RuntimeError("SHARED_RUNNER_UNIVERSE_MISMATCH: owner rotating")
            return super().start(universe)

    def factory(symbol):
        feeds[symbol] = RotationFeed(symbol)
        return feeds[symbol]

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        option_feed_factory=factory,
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    try:
        runtime.refresh_once()
        bank = feeds["BANKNIFTY_MONTHLY"]
        nifty = feeds["NIFTY_WEEKLY"]
        committed = runtime._universe_tokens["BANKNIFTY_MONTHLY"]
        old_sampler = runtime._samplers["BANKNIFTY_MONTHLY"]
        nifty_sampler = runtime._samplers["NIFTY_WEEKLY"]
        assert len(committed) == 22
        assert bank.start_calls == nifty.start_calls == 1

        bank.reject_next_attach = True
        spot.prices["BANKNIFTY"] = SpotSnapshot(1000.0, 11_000_000_000)
        runtime.refresh_once()
        assert bank.resolved_universe() is None
        assert "BANKNIFTY_MONTHLY" not in runtime._universe_tokens
        assert runtime._last_error["BANKNIFTY_MONTHLY"] == "SHARED_RUNNER_UNIVERSE_MISMATCH"

        # Spot returns to the prior ATM; the cached tokens match, but the
        # actual consumer is detached. A second transient rejection must
        # remain visible and a later refresh must retry the same tuple.
        spot.prices["BANKNIFTY"] = SpotSnapshot(900.0, 12_000_000_000)
        bank.reject_next_attach = True
        runtime.refresh_once()
        assert bank.start_calls == 3
        assert bank.resolved_universe() is None
        assert "BANKNIFTY_MONTHLY" in runtime._last_error

        runtime.refresh_once()
        assert bank.start_calls == 4
        assert bank.started
        assert bank.resolved_universe().tokens == committed
        assert "BANKNIFTY_MONTHLY" not in runtime._last_error
        assert runtime._samplers["BANKNIFTY_MONTHLY"].inherited_from is old_sampler
        assert not old_sampler.started
        assert runtime._samplers["BANKNIFTY_MONTHLY"].started

        runtime.refresh_once()
        assert bank.start_calls == 4
        assert nifty.start_calls == 1
        assert runtime._samplers["NIFTY_WEEKLY"] is nifty_sampler
    finally:
        runtime.stop()


def test_runtime_retains_option_feed_when_subscription_start_partially_fails():
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 200, 10)
    )
    created = {}

    class PartiallyFailingFeed(FakeOptionFeed):
        def __init__(self, symbol):
            super().__init__(symbol)
            self.stop_calls = 0

        def start(self, universe):
            self.universe = universe
            # Simulate the common feed registering this consumer before an
            # exception is raised by a later subscription operation.
            raise RuntimeError("partial option subscription failure")

        def stop(self):
            self.stop_calls += 1
            self.started = False

    def factory(symbol):
        created[symbol] = PartiallyFailingFeed(symbol)
        return created[symbol]

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=FakeSpotFeed(),
        option_feed_factory=factory,
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    runtime.refresh_once()
    feed = created["NIFTY_WEEKLY"]
    assert runtime._option_feeds["NIFTY_WEEKLY"] is feed
    assert runtime._last_error["NIFTY_WEEKLY"] == "RuntimeError"

    stopped = runtime.stop()
    assert stopped["status"] == "STOPPED"
    assert feed.stop_calls >= 1



def test_runtime_rolls_weekly_expiry_forward_after_1530_ist(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 9, 15, 31, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "09NOV2026", 100, 10)
        + make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
    )
    created = {}

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=FakeSpotFeed(),
        option_feed_factory=lambda symbol: created.setdefault(
            symbol, FakeOptionFeed(symbol)
        ),
        clock_ns=lambda: 20_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    result = runtime.refresh_once()

    assert result["option_chains"]["NIFTY_WEEKLY"]["universe_tokens"] == 26
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-12"
    assert all(
        contract.expiry == "2026-11-12"
        for contract in created["NIFTY_WEEKLY"].universe.contracts
    )



def test_runtime_uses_stale_spot_only_for_universe_then_recovers_on_fresh_tick(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 10, 8, 30, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "17NOV2026", 100, 10)
        + make_rows("NIFTY", "24NOV2026", 100, 10)
    )
    spot = FakeSpotFeed()
    spot.prices = {}  # exchange closed: no fresh spot, but a persisted last price exists
    created = {}
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        option_feed_factory=lambda symbol: created.setdefault(symbol, FakeOptionFeed(symbol)),
        clock_ns=lambda: 20_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    closed = runtime.refresh_once()
    assert closed["option_chains"]["NIFTY_WEEKLY"]["universe_tokens"] == 26
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-17"
    assert "USING_LAST_SPOT_FOR_UNIVERSE_ONLY" in closed["option_chains"]["NIFTY_WEEKLY"]["error"]
    assert runtime._samplers["NIFTY_WEEKLY"].snapshot()["status"] == "WAITING"
    assert closed["signals"]["NIFTY_WEEKLY"]["signals_allowed"] is False
    assert closed["early_move"]["NIFTY_WEEKLY"]["signals_allowed"] is False

    # A new market tick becomes fresh; the same refresh loop resumes live sampling.
    spot.prices["NIFTY"] = SpotSnapshot(120.0, 20_000_000_000)
    live = runtime.refresh_once()
    assert live["option_chains"]["NIFTY_WEEKLY"]["universe_tokens"] == 26
    assert runtime._samplers["NIFTY_WEEKLY"].snapshot()["status"] == "LIVE"
    assert created["NIFTY_WEEKLY"].universe.atm_strike == 120.0



def test_runtime_without_shared_runner_uses_only_noop_transports():
    from app.scanner.iv_skew_flip.runtime import _DisabledIVMarketDataTransport

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )

    assert isinstance(runtime.spot_feed.feed, _DisabledIVMarketDataTransport)
    assert runtime.future_feed.snapshot()["status"] == "DISABLED_BY_SCOPE"
    option_feed = runtime.option_feed_factory("NIFTY_WEEKLY")
    assert isinstance(option_feed.feed, _DisabledIVMarketDataTransport)
    equity_feed = runtime.equity_feed_factory()
    assert isinstance(equity_feed.feed, _DisabledIVMarketDataTransport)
    assert runtime.snapshot()["market_data_connection"]["isolation"] == "SHARED_RUNNER_REQUIRED"

    assert runtime.stop()["status"] == "STOPPED"


def test_nifty_weekly_and_banknifty_monthly_keep_tomorrows_expiry_then_roll_after_close(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = {"value": datetime(2026, 11, 23, 15, 31, tzinfo=IST)}
    rows = (
        make_rows("NIFTY", "24NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("NIFTY", "03DEC2026", 100, 10)
        + make_rows("NIFTY", "31DEC2026", 100, 10)
        + make_rows("BANKNIFTY", "24NOV2026", 200, 100)
        + make_rows("BANKNIFTY", "29DEC2026", 200, 100)
    )
    created = {}
    spot = FakeSpotFeed()
    # Keep the synthetic spot inside the positive BANKNIFTY strike ladder.
    spot.prices["BANKNIFTY"] = SpotSnapshot(700.0, 10_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        option_feed_factory=lambda stream_id: created.setdefault(
            stream_id, FakeOptionFeed(stream_id)
        ),
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now["value"],
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    # It is already after 15:30 on the prior day; tomorrow's listed expiries
    # must remain selected for both independently configured chains.
    runtime.refresh_once()
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-24"
    assert "BANKNIFTY_MONTHLY" in created, (
        f"BANKNIFTY Monthly feed did not initialize: {runtime._last_error!r}"
    )
    assert created["BANKNIFTY_MONTHLY"].universe.expiry == "2026-11-24"

    # After each actual expiry day closes, both streams move to their next
    # eligible expiry; NIFTY may use the remaining front monthly contract.
    now["value"] = datetime(2026, 11, 24, 15, 31, tzinfo=IST)
    runtime.refresh_once()
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-26"
    assert created["NIFTY_WEEKLY"].universe.expiry_type == "MONTHLY"
    assert created["BANKNIFTY_MONTHLY"].universe.expiry == "2026-12-29"
    runtime.stop()


def test_expiry_selection_does_not_skip_tomorrows_expiry_after_1530():
    before_expiry_day_close = datetime(2026, 11, 16, 15, 31, tzinfo=IST)
    before_expiry_close = datetime(2026, 11, 17, 15, 29, 59, tzinfo=IST)
    at_expiry_close = datetime(2026, 11, 17, 15, 30, 0, tzinfo=IST)
    next_day = datetime(2026, 11, 18, 9, 15, tzinfo=IST)

    # The expiry is tomorrow, so a prior-day post-close refresh must retain it.
    assert _universe_selection_date(
        before_expiry_day_close, ("2026-11-17", "2026-11-24")
    ).isoformat() == "2026-11-16"
    # Keep today's listed expiry until the actual 15:30 IST close.
    assert _universe_selection_date(
        before_expiry_close, ("2026-11-17", "2026-11-24")
    ).isoformat() == "2026-11-17"
    # Once today's expiry has closed, select the next listed expiry.
    assert _universe_selection_date(
        at_expiry_close, ("2026-11-17", "2026-11-24")
    ).isoformat() == "2026-11-18"
    # The next day stays on the new selection date; no second roll occurs.
    assert _universe_selection_date(
        next_day, ("2026-11-24",)
    ).isoformat() == "2026-11-18"


def test_monthly_expiry_selection_rolls_only_after_current_month_expiry_close():
    before_close = datetime(2026, 11, 24, 15, 29, 59, tzinfo=IST)
    after_close = datetime(2026, 11, 24, 15, 30, 0, tzinfo=IST)
    next_day = datetime(2026, 11, 25, 9, 15, tzinfo=IST)

    assert _universe_selection_date(
        before_close, ("2026-11-24", "2026-12-29")
    ).isoformat() == "2026-11-24"
    assert _universe_selection_date(
        after_close, ("2026-11-24", "2026-12-29")
    ).isoformat() == "2026-11-25"
    assert _universe_selection_date(
        next_day, ("2026-12-29",)
    ).isoformat() == "2026-11-25"



def test_runtime_start_waits_for_lifecycle_transaction_lock():
    from threading import Event, Thread

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    entered = Event()
    finished = Event()
    errors = []

    def start_runtime():
        entered.set()
        try:
            runtime.start(instruments=[])
        except Exception as exc:
            errors.append(exc)
        finally:
            finished.set()

    runtime._lifecycle_lock.acquire()
    worker = Thread(target=start_runtime)
    worker.start()
    try:
        assert entered.wait(2)
        assert finished.is_set() is False
    finally:
        runtime._lifecycle_lock.release()
    worker.join(timeout=2)

    assert finished.is_set()
    assert len(errors) == 1
    assert "instrument master is empty" in str(errors[0])


def test_runtime_stop_waits_for_lifecycle_transaction_lock():
    from threading import Event, Thread

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    entered = Event()
    finished = Event()
    results = []

    def stop_runtime():
        entered.set()
        results.append(runtime.stop())
        finished.set()

    runtime._lifecycle_lock.acquire()
    worker = Thread(target=stop_runtime)
    worker.start()
    try:
        assert entered.wait(2)
        assert finished.is_set() is False
    finally:
        runtime._lifecycle_lock.release()
    worker.join(timeout=2)

    assert finished.is_set()
    assert results[0]["status"] == "STOPPED"



def test_runtime_snapshot_requires_nonblank_telegram_credentials(monkeypatch):
    from app.core.config import settings

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", False)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "   ")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_CHAT_IDS", "")
    snapshot = runtime.snapshot()
    assert snapshot["telegram_alerts_enabled"] is True
    assert snapshot["orders_enabled"] is False
    assert snapshot["iv_source_policy"]["signal_source"] == "ANGEL_ONE_OPTION_GREEKS"
    assert snapshot["iv_source_policy"]["model_iv_in_live_signals"] is False
    assert snapshot["iv_source_policy"]["local_iv_fallback_enabled"] is False
    assert snapshot["telegram_configuration"]["enabled"] is True
    assert snapshot["telegram_configuration"]["configured"] is False
    assert snapshot["telegram_configured"] is False

    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "   ")
    monkeypatch.setattr(settings, "TELEGRAM_ADMIN_CHAT_IDS", " 67890, 24680 ")
    assert runtime.snapshot()["telegram_configured"] is True
    assert runtime.snapshot()["telegram_configuration"]["chat_id_source"] == "TELEGRAM_ADMIN_CHAT_IDS"

    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")
    assert runtime.snapshot()["telegram_configured"] is True
    assert runtime.snapshot()["telegram_configuration"]["chat_id_source"] == "TELEGRAM_CHAT_ID"



def test_runtime_page_update_callback_is_best_effort_and_observational():
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_ns=lambda: 20_000_000_000,
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    updates = []
    runtime.set_page_update_callback(updates.append)

    snapshot = runtime.refresh_once()

    assert updates == [snapshot]
    runtime.set_page_update_callback(None)


def test_runtime_attaches_to_shared_index_runner_without_owning_feed_lifecycle():
    from app.scanner.iv_skew_flip.shared_runner_feed import (
        IVSharedRunnerOptionFeedAdapter,
        IVSharedRunnerSpotFeedAdapter,
    )

    class SharedState:
        def records_snapshot(self):
            return []

    class SharedRunner:
        def __init__(self):
            self.state = SharedState()
            self.lifecycle = type("Lifecycle", (), {
                "option_descriptors": lambda _self: (),
            })()
            self.stop_calls = 0

        def snapshot(self):
            return {
                "enabled": True,
                "initial_option_bootstrap_done": True,
                "state": {"instrument_count": 0},
            }

        def stop(self):
            self.stop_calls += 1

    class Manager:
        def __init__(self):
            self.close_calls = 0

        def snapshot(self):
            return {"socket_count": 3}

        def close(self):
            self.close_calls += 1

    shared_runner = SharedRunner()
    manager = Manager()
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        shared_runner=shared_runner,
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )

    assert isinstance(runtime.spot_feed, IVSharedRunnerSpotFeedAdapter)
    option_feed = runtime.option_feed_factory("BANKNIFTY_MONTHLY")
    assert isinstance(option_feed, IVSharedRunnerOptionFeedAdapter)
    snapshot = runtime.snapshot()
    connection = snapshot["market_data_connection"]
    assert connection["isolation"] == "SHARED_INDEX_MARKET_DATA_RUNNER"
    assert connection["iv_owns_subscriptions"] is False
    assert connection["iv_owns_shared_runner"] is False
    assert connection["global_socket_limit"] == 3

    stopped = runtime.stop()
    assert stopped["status"] == "STOPPED"
    assert shared_runner.stop_calls == 0

def test_shared_runner_expiry_selection_rolls_banknifty_monthly_only_after_close():
    from app.market_data.shared_index_market_data_runner import choose_locked_expiry

    rows = (
        make_rows("BANKNIFTY", "26NOV2026", 200, 100)
        + make_rows("BANKNIFTY", "31DEC2026", 200, 100)
    )
    before_close = datetime(2026, 11, 26, 15, 29, 59, tzinfo=IST)
    at_close = datetime(2026, 11, 26, 15, 30, 0, tzinfo=IST)
    prior_day_after_close = datetime(2026, 11, 25, 15, 31, 0, tzinfo=IST)

    assert choose_locked_expiry(rows, "BANKNIFTY", now=prior_day_after_close) == "2026-11-26"
    assert choose_locked_expiry(rows, "BANKNIFTY", now=before_close) == "2026-11-26"
    assert choose_locked_expiry(rows, "BANKNIFTY", now=at_close) == "2026-12-31"

def test_banknifty_telegram_alert_is_identified_as_monthly_pilot(monkeypatch):
    import json
    import app.scanner.iv_skew_flip.runtime as runtime_module
    from app.core.config import settings

    class Response:
        def __enter__(self):
            return self
        def __exit__(self, *_args):
            return False
        def read(self):
            return b'{"ok": true}'

    captured = {}
    def fake_urlopen(request, timeout):
        captured["body"] = json.loads(request.data.decode("utf-8"))
        captured["timeout"] = timeout
        return Response()

    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", False)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "test-chat")
    monkeypatch.setattr(runtime_module, "urlopen", fake_urlopen)

    runtime_module.IVSkewFlipRuntime._telegram_sender({
        "underlying": "BANKNIFTY", "strategy": "IV_VOLUME_MOMENTUM",
        "direction": "BULLISH", "option_type": "CE", "strike": 58000,
        "expiry": "2026-11-26", "spot": 58100, "premium": 125,
        "iv_change_points": 0.25, "volume_ratio": 3.0,
        "observed_at_ns": 1_800_000_000_000_000_000, "event_id": 7,
        "reason": "test alert",
    })

    message = captured["body"]["text"]
    assert "BANKNIFTY MONTHLY IV EARLY ENTRY" in message
    assert "PILOT THRESHOLDS" in message
    assert "forward validation pending" in message
    assert "test-chat" == captured["body"]["chat_id"]
    assert captured["timeout"] == 5



def test_broker_snapshot_readiness_waits_for_each_chain_and_spot_independently():
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 25, 10, 0, tzinfo=IST),
    )
    runtime._started = True

    assert runtime.broker_snapshot_ready("NIFTY_WEEKLY") is False
    assert runtime.broker_snapshot_ready("BANKNIFTY_MONTHLY") is False
    assert runtime.broker_snapshot_ready("NIFTY_MONTHLY") is False

    nifty = FakeOptionFeed("NIFTY_WEEKLY")
    nifty.universe = type("Universe", (), {"underlying": "NIFTY"})()
    runtime._option_feeds["NIFTY_WEEKLY"] = nifty
    assert runtime.broker_snapshot_ready("NIFTY_WEEKLY") is True
    assert runtime.broker_snapshot_ready("BANKNIFTY_MONTHLY") is False

    bank = FakeOptionFeed("BANKNIFTY_MONTHLY")
    bank.universe = type("Universe", (), {"underlying": "BANKNIFTY"})()
    runtime._option_feeds["BANKNIFTY_MONTHLY"] = bank
    assert runtime.broker_snapshot_ready("BANKNIFTY_MONTHLY") is True

    runtime._stopping = True
    assert runtime.broker_snapshot_ready("BANKNIFTY_MONTHLY") is False
    runtime._stopping = False
    runtime._started = False
    assert runtime.broker_snapshot_ready("BANKNIFTY_MONTHLY") is False


def test_production_iv_runtime_uses_bounded_three_second_refresh_cadence():
    import ast

    main_path = Path(__file__).resolve().parents[1] / "app" / "main.py"
    tree = ast.parse(main_path.read_text(encoding="utf-8"))
    constructor = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "IVSkewFlipRuntime"
    )
    refresh = next(
        keyword.value for keyword in constructor.keywords
        if keyword.arg == "refresh_seconds"
    )
    assert isinstance(refresh, ast.Constant) and refresh.value == 3.0

def test_production_shared_runner_mode_uses_read_only_adapters_without_direct_manager():
    from app.scanner.iv_skew_flip.shared_runner_feed import (
        IVSharedRunnerOptionFeedAdapter,
        IVSharedRunnerSpotFeedAdapter,
    )

    class SharedRunner:
        def health_snapshot(self):
            return {"enabled": True, "initial_option_bootstrap_done": True}

    runner = SharedRunner()
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        shared_runner=runner,
        feed_manager=None,
    )

    assert runtime.feed_manager is None
    assert isinstance(runtime.spot_feed, IVSharedRunnerSpotFeedAdapter)
    assert isinstance(
        runtime.option_feed_factory("NIFTY_WEEKLY"),
        IVSharedRunnerOptionFeedAdapter,
    )



def test_shared_runner_mode_never_constructs_an_iv_owned_future_websocket_feed():
    from app.scanner.iv_skew_flip.shared_runner_feed import IVSharedRunnerFutureFeedAdapter

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        shared_runner=object(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )

    assert isinstance(runtime.future_feed, IVSharedRunnerFutureFeedAdapter)
    assert not hasattr(runtime.future_feed, "feed")
    assert runtime.future_feed.snapshot()["status"] == "STOPPED"
    assert runtime.future_feed.snapshot()["owns_subscriptions"] is False
    assert runtime.spot_feed.snapshot()["subscription_owner"] == "shared-index-market-data"

def test_runtime_snapshot_uses_readiness_without_full_shared_runner_health():
    class SharedRunner:
        def readiness_snapshot(self):
            return {"enabled": True, "initial_option_bootstrap_done": True}

        def health_snapshot(self):
            raise AssertionError("runtime status snapshot must not build full runner diagnostics")

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        shared_runner=SharedRunner(),
    )

    snapshot = runtime.snapshot()

    assert snapshot["market_data_connection"]["runner"] == {
        "enabled": True,
        "initial_option_bootstrap_done": True,
    }
    assert runtime.stop()["status"] == "STOPPED"


def test_runtime_snapshot_builds_each_feed_and_sampler_view_once():
    class CountingSnapshot:
        def __init__(self, payload):
            self.payload = payload
            self.calls = 0

        def snapshot(self):
            self.calls += 1
            return dict(self.payload)

    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]))
    feeds = {
        "NIFTY_WEEKLY": CountingSnapshot({"status": "LIVE", "consumer": "nifty"}),
        "BANKNIFTY_MONTHLY": CountingSnapshot({"status": "LIVE", "consumer": "banknifty"}),
    }
    samplers = {
        "NIFTY_WEEKLY": CountingSnapshot({"status": "RUNNING"}),
        "BANKNIFTY_MONTHLY": CountingSnapshot({"status": "RUNNING"}),
    }
    runtime._option_feeds = feeds
    runtime._samplers = samplers

    snapshot = runtime.snapshot()

    assert all(feed.calls == 1 for feed in feeds.values())
    assert all(sampler.calls == 1 for sampler in samplers.values())
    assert snapshot["option_chains"]["NIFTY_WEEKLY"]["option_feed"] == snapshot["indices"]["NIFTY"]["option_feed"]
    assert snapshot["option_chains"]["BANKNIFTY_MONTHLY"]["sampler"] == snapshot["indices"]["BANKNIFTY"]["sampler"]


def test_runtime_evaluates_required_fresh_pairs_when_outer_contracts_are_stale():
    from app.scanner.iv_skew_flip.engine import OptionQuote

    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    now_ns = 10_000_000_000
    quotes = (
        OptionQuote("NIFTY", "2026-11-06", 100, "CE", now_ns, 100, token="atm-ce",
                    broker_iv=0.20, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
        OptionQuote("NIFTY", "2026-11-06", 100, "PE", now_ns, 100, token="atm-pe",
                    broker_iv=0.18, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
        OptionQuote("NIFTY", "2026-11-06", 110, "CE", now_ns, 100, token="otm-ce",
                    broker_iv=0.21, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
        OptionQuote("NIFTY", "2026-11-06", 90, "PE", now_ns, 100, token="otm-pe",
                    broker_iv=0.19, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
    )

    class PartialFreshOptionFeed:
        def latest_quotes(self):
            return quotes

        def snapshot(self, now_ns=None):
            return {
                "status": "PARTIAL",
                "expected_contracts": 22,
                "fresh_contracts": 4,
                "missing_contracts": 18,
            }

    class PartialBrokerIVCache:
        def snapshot(self):
            return {"status": "READY"}

        def enrich_available(self, stream_id, current_quotes, now_ns=None):
            assert stream_id == "NIFTY_WEEKLY"
            return tuple(current_quotes)

    class Sampler:
        def snapshot(self):
            return {"status": "RUNNING"}

        def oi_reference(self, token, lookback_seconds=300):
            return None

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_ns=lambda: now_ns,
        clock_datetime=lambda: now,
        broker_iv_cache=PartialBrokerIVCache(),
    )
    runtime._option_feeds["NIFTY_WEEKLY"] = PartialFreshOptionFeed()
    runtime._samplers["NIFTY_WEEKLY"] = Sampler()

    assert runtime._evaluate_symbol(
        "NIFTY_WEEKLY", CHAIN_CONFIGS[0][1], now, now_ns,
    ) is True
    signal = runtime.snapshot()["signals"]["NIFTY_WEEKLY"]
    assert signal["data_ready"] is True
    assert signal["signals_allowed"] is False
    assert signal["strategies"][0]["status"] == "SIGNAL"
    assert signal["strategies"][1]["status"] == "NEUTRAL"
    assert signal["confluence"]["status"] != "SIGNAL"


def test_runtime_does_not_shift_atm_when_selected_atm_quotes_are_missing():
    from types import SimpleNamespace
    from app.scanner.iv_skew_flip.engine import OptionQuote

    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    now_ns = 10_000_000_000
    contracts = tuple(
        SimpleNamespace(strike=strike, option_type=side, token=f"{strike}-{side}")
        for strike in (90, 100, 110) for side in ("CE", "PE")
    )
    universe = SimpleNamespace(underlying="NIFTY", expiry="2026-11-06", contracts=contracts)
    quotes = (
        OptionQuote("NIFTY", universe.expiry, 110, "CE", now_ns, 100, token="110-CE",
                    broker_iv=0.21, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
        OptionQuote("NIFTY", universe.expiry, 90, "PE", now_ns, 100, token="90-PE",
                    broker_iv=0.19, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
    )

    class PartialFeed:
        def latest_quotes(self):
            return quotes

        def resolved_universe(self):
            return universe

        def snapshot(self):
            return {
                "status": "PARTIAL",
                "expected_contracts": len(universe.contracts),
                "fresh_contracts": len(quotes),
                "missing_contracts": len(universe.contracts) - len(quotes),
            }

    class Cache:
        def snapshot(self):
            return {"status": "READY"}

        def enrich_available(self, stream_id, current_quotes, now_ns=None):
            return tuple(current_quotes)

    class Sampler:
        def snapshot(self):
            return {"status": "RUNNING"}

        def oi_reference(self, token, lookback_seconds=300):
            return None

    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed(),
        clock_ns=lambda: now_ns, clock_datetime=lambda: now,
        broker_iv_cache=Cache(),
    )
    runtime._option_feeds["NIFTY_WEEKLY"] = PartialFeed()
    runtime._samplers["NIFTY_WEEKLY"] = Sampler()

    runtime._evaluate_symbol("NIFTY_WEEKLY", CHAIN_CONFIGS[0][1], now, now_ns)
    signal = runtime.snapshot()["signals"]["NIFTY_WEEKLY"]
    assert signal["data_ready"] is False
    assert signal["signals_allowed"] is False
    assert "valid ATM CE and PE" in signal["strategies"][0]["reason"]
    assert "CE and PE pair missing" in signal["strategies"][1]["reason"]


def test_iv_on_off_race_stop_cannot_overtake_partial_startup():
    """OFF must wait until the complete ON transaction has unwound/committed."""
    from threading import Event, Thread
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    start_entered = Event()
    release_start = Event()
    stop_entered = Event()
    order = []

    def blocked_start(*, instruments=None):
        order.append("start-enter")
        start_entered.set()
        assert release_start.wait(2.0)
        order.append("start-exit")
        return {"status": "RUNNING"}

    def blocked_stop():
        order.append("stop")
        stop_entered.set()
        return {"status": "STOPPED"}

    runtime._start_locked = blocked_start
    runtime._stop_locked = blocked_stop
    start_thread = Thread(target=lambda: runtime.start(instruments=[]))
    start_thread.start()
    assert start_entered.wait(1.0)

    stop_thread = Thread(target=runtime.stop)
    stop_thread.start()
    assert not stop_entered.wait(0.05), "OFF must not enter during the ON transaction"

    release_start.set()
    start_thread.join(timeout=1.0)
    stop_thread.join(timeout=1.0)
    assert not start_thread.is_alive()
    assert not stop_thread.is_alive()
    assert order == ["start-enter", "start-exit", "stop"]


def test_iv_on_waits_until_off_cleanup_transaction_finishes():
    """A new ON must not clear lifecycle state while OFF still owns cleanup."""
    from threading import Event, Thread
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    stop_entered = Event()
    release_stop = Event()
    start_entered = Event()
    order = []

    def blocked_stop():
        order.append("stop-enter")
        stop_entered.set()
        assert release_stop.wait(2.0)
        order.append("stop-exit")
        return {"status": "STOPPED"}

    def blocked_start(*, instruments=None):
        order.append("start")
        start_entered.set()
        return {"status": "RUNNING"}

    runtime._stop_locked = blocked_stop
    runtime._start_locked = blocked_start
    stop_thread = Thread(target=runtime.stop)
    stop_thread.start()
    assert stop_entered.wait(1.0)

    start_thread = Thread(target=lambda: runtime.start(instruments=[]))
    start_thread.start()
    assert not start_entered.wait(0.05), "ON must wait for OFF cleanup to finish"

    release_stop.set()
    stop_thread.join(timeout=1.0)
    start_thread.join(timeout=1.0)
    assert not stop_thread.is_alive()
    assert not start_thread.is_alive()
    assert order == ["stop-enter", "stop-exit", "start"]


def test_runtime_selects_current_nifty_weekly_expiry_before_close_and_rolls_after_close(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    rows = (
        make_rows("NIFTY", "09NOV2026", 100, 10)
        + make_rows("NIFTY", "12NOV2026", 100, 10)
        + make_rows("NIFTY", "26NOV2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 900, 100)
    )
    spot = FakeSpotFeed()
    spot.prices["BANKNIFTY"] = SpotSnapshot(900.0, 10_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    created = {}

    def build_runtime(now):
        runtime = IVSkewFlipRuntime(
            instrument_master=FakeMaster(rows),
            spot_feed=spot,
            option_feed_factory=lambda stream_id: created.setdefault(
                stream_id, FakeOptionFeed(stream_id)
            ),
            clock_ns=lambda: 10_000_000_000,
            clock_datetime=lambda: now,
        )
        runtime._rows_by_stream = {
            stream_id: runtime._rows_for_symbol(rows, config.symbol)
            for stream_id, config in CHAIN_CONFIGS
        }
        return runtime

    before_close = build_runtime(datetime(2026, 11, 9, 15, 29, tzinfo=IST))
    selected = before_close.refresh_once()
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-09"
    assert selected["option_chains"]["NIFTY_WEEKLY"]["expiry_selection"]["selector"] == "SHARED_RUNNER_AUTHORITATIVE"
    before_close.stop()

    created.clear()
    after_close = build_runtime(datetime(2026, 11, 9, 15, 31, tzinfo=IST))
    rolled = after_close.refresh_once()
    assert created["NIFTY_WEEKLY"].universe.expiry == "2026-11-12"
    assert rolled["option_chains"]["NIFTY_WEEKLY"]["expiry_selection"]["selected_expiry"] == "2026-11-12"
    after_close.stop()


def test_runtime_banknifty_monthly_rolls_only_to_next_listed_monthly_expiry(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 26, 15, 31, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "03DEC2026", 100, 10)
        + make_rows("NIFTY", "31DEC2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 900, 100)
        + make_rows("BANKNIFTY", "31DEC2026", 900, 100)
    )
    spot = FakeSpotFeed()
    spot.prices["BANKNIFTY"] = SpotSnapshot(900.0, 10_000_000_000)
    spot.last_prices["BANKNIFTY"] = spot.prices["BANKNIFTY"]
    created = {}
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        option_feed_factory=lambda stream_id: created.setdefault(stream_id, FakeOptionFeed(stream_id)),
        clock_ns=lambda: 10_000_000_000,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    result = runtime.refresh_once()
    assert created["BANKNIFTY_MONTHLY"].universe.expiry == "2026-12-31"
    assert result["option_chains"]["BANKNIFTY_MONTHLY"]["expiry_selection"]["selected_expiry"] == "2026-12-31"
    runtime.stop()

def test_early_move_withholds_alerts_when_selected_option_coverage_is_partial():
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    now_ns = 10_000_000_000
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_ns=lambda: now_ns,
        clock_datetime=lambda: now,
    )

    class PartialOptionFeed:
        def latest_quotes(self):
            return [object()] * 21

        def snapshot(self, now_ns=None):
            return {
                "status": "PARTIAL",
                "expected_contracts": 22,
                "fresh_contracts": 21,
                "missing_contracts": 1,
            }

        def resolved_universe(self):
            return type("Universe", (), {"strike_step": 50.0})()

    class CountingSampler:
        configured_expiry = "2026-11-12"

        def __init__(self):
            self.snapshot_calls = 0

        def snapshot(self):
            self.snapshot_calls += 1
            return {"raw_live_metrics": []}

    class CountingDetector:
        def __init__(self):
            self.calls = 0

        def update(self, **kwargs):
            self.calls += 1
            return {"state": "CONFIRMED", "signals_allowed": True}

    class CountingAlerts:
        def __init__(self):
            self.calls = 0

        def evaluate(self, **kwargs):
            self.calls += 1

        def snapshot(self, _underlying="NIFTY"):
            return {}

        def snapshot_all(self):
            return {}

    feed = PartialOptionFeed()
    sampler = CountingSampler()
    detector = CountingDetector()
    alerts = CountingAlerts()
    runtime._option_feeds["NIFTY_WEEKLY"] = feed
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._early_move_detectors["NIFTY_WEEKLY"] = detector
    runtime._early_entry_alerts = alerts

    runtime._evaluate_early_move(now_ns)

    result = runtime._early_move["NIFTY_WEEKLY"]
    assert result["state"] == "WATCH"
    assert result["signals_allowed"] is False
    assert result["baseline_status"] == "WAITING_FOR_COMPLETE_OPTION_UNIVERSE"
    assert "21/22" in result["reason"]
    assert detector.calls == 0
    assert alerts.calls == 0
    assert sampler.snapshot_calls == 0
    runtime.stop()


def test_runtime_health_status_uses_worker_shared_runner_and_refresh_diagnostics():
    class SharedRunner:
        def __init__(self, ready=True):
            self.ready = ready

        def readiness_snapshot(self):
            return {
                "enabled": self.ready,
                "initial_option_bootstrap_done": self.ready,
            }

    class Worker:
        def __init__(self, alive=True):
            self.alive = alive

        def is_alive(self):
            return self.alive

    now_ns = 100_000_000_000

    def build(*, ready=True, alive=True, refreshed=True, errors=None):
        runtime = IVSkewFlipRuntime(
            instrument_master=FakeMaster([]),
            spot_feed=FakeSpotFeed(),
            shared_runner=SharedRunner(ready),
            clock_ns=lambda: now_ns,
            clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
        )
        runtime._started = True
        runtime._thread = Worker(alive)
        runtime._telegram_thread = Worker()
        runtime._last_refresh_ns = now_ns if refreshed else None
        runtime._last_error = dict(errors or {})
        return runtime

    waiting = build(ready=False)
    assert waiting.snapshot()["health"]["status"] == "WAITING_FOR_SHARED_FEED"

    starting = build(refreshed=False)
    assert starting.snapshot()["health"]["status"] == "STARTING"

    running = build()
    health = running.snapshot()["health"]
    assert health["status"] == "RUNNING"
    assert health["worker_alive"] is True
    assert health["shared_runner_ready"] is True
    assert health["last_refresh_age_ms"] == 0

    degraded = build(errors={"NIFTY_WEEKLY": "WAITING_FOR_SPOT"})
    assert degraded.snapshot()["health"]["status"] == "DEGRADED"

    sender_down = build()
    sender_down._telegram_thread = Worker(False)
    assert sender_down.snapshot()["health"]["status"] == "DEGRADED"
    assert sender_down.snapshot()["health"]["telegram_worker_alive"] is False

    crashed = build(alive=False)
    assert crashed.snapshot()["health"]["status"] == "ERROR"

    for runtime in (waiting, starting, running, degraded, sender_down, crashed):
        runtime._started = False
        runtime._thread = None
        runtime._telegram_thread = None
        runtime.stop()



def test_expiry_selection_is_published_when_spot_has_never_arrived():
    """Listed BANKNIFTY monthly expiry remains visible even without any spot tick."""
    now = datetime(2026, 11, 25, 10, 0, tzinfo=IST)
    rows = (
        make_rows("NIFTY", "03DEC2026", 100, 10)
        + make_rows("NIFTY", "31DEC2026", 100, 10)
        + make_rows("BANKNIFTY", "26NOV2026", 900, 100)
        + make_rows("BANKNIFTY", "31DEC2026", 900, 100)
    )
    spot = FakeSpotFeed()
    spot.prices.clear()
    spot.last_prices.clear()
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(rows),
        spot_feed=spot,
        clock_datetime=lambda: now,
    )
    runtime._rows_by_stream = {
        stream_id: runtime._rows_for_symbol(rows, config.symbol)
        for stream_id, config in CHAIN_CONFIGS
    }

    result = runtime.refresh_once()

    bank = result["option_chains"]["BANKNIFTY_MONTHLY"]
    assert bank["expiry_selection"]["selected_expiry"] == "2026-11-26"
    assert bank["option_feed"]["status"] == "WAITING_FOR_SPOT"
    assert "WAITING_FOR_SPOT" in (bank["error"] or "")
    assert runtime._option_feeds.get("BANKNIFTY_MONTHLY") is None
    runtime.stop()

def test_dashboard_iv_reports_chain_failure_and_redacts_raw_broker_error():
    from types import SimpleNamespace
    cache = SimpleNamespace(snapshot=lambda: {"status": "RUNNING", "chains": {
        "NIFTY_WEEKLY": {"status": "ERROR", "expected_contracts": 26, "fresh_contracts": 0,
            "error_category": "BROKER_NO_DATA", "broker_error_code": "AB9019", "error_message": "private broker response"},
    }})
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed(), broker_iv_cache=cache)
    runtime._last_error = {"BANKNIFTY_MONTHLY": "SHARED_RUNNER_UNIVERSE_MISMATCH: private context"}
    data = runtime.dashboard_health({"enabled": True, "initial_option_bootstrap_done": True})
    assert data["iv_source_policy"]["model_iv_in_live_signals"] is False
    assert data["iv_source_policy"]["local_iv_fallback_enabled"] is False
    assert data["chain_health"]["BANKNIFTY_MONTHLY"] == {"status": "REFRESH_FAILED", "universe_contracts": 0, "error_code": "SHARED_RUNNER_UNIVERSE_MISMATCH"}
    assert data["chain_health"]["NIFTY_WEEKLY"]["status"] == "WAITING_FOR_UNIVERSE"
    chain = data["broker_iv"]["chains"]["NIFTY_WEEKLY"]
    assert chain["error_category"] == "BROKER_NO_DATA" and chain["broker_error_code"] == "AB9019"
    assert "error_message" not in chain


def test_cached_spot_does_not_mask_actual_chain_refresh_failure(monkeypatch):
    now = datetime(2026, 11, 10, 8, 30, tzinfo=IST)
    rows = make_rows("NIFTY", "17NOV2026", 100, 10) + make_rows("NIFTY", "24NOV2026", 100, 10)
    spot = FakeSpotFeed(); spot.prices = {}
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster(rows), spot_feed=spot, clock_datetime=lambda: now)
    runtime._rows_by_stream = {key: runtime._rows_for_symbol(rows, cfg.symbol) for key, cfg in CHAIN_CONFIGS}
    def failed_refresh(stream_id, *_args):
        runtime._last_error[stream_id] = "SHARED_RUNNER_UNIVERSE_MISMATCH"
    monkeypatch.setattr(runtime, "_refresh_stream", failed_refresh)
    runtime.refresh_once()
    assert runtime._last_error["NIFTY_WEEKLY"] == "SHARED_RUNNER_UNIVERSE_MISMATCH"


def test_refresh_heartbeat_uses_completion_and_exposes_cycle_timing(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module

    wall = [100_000_000_000]
    mono = [1_000_000_000]
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster([]),
        spot_feed=FakeSpotFeed(),
        clock_ns=lambda: wall[0],
        clock_datetime=lambda: datetime(2026, 11, 6, 10, 0, tzinfo=IST),
    )
    monkeypatch.setattr(runtime_module, "monotonic_ns", lambda: mono[0])
    monkeypatch.setattr(runtime, "_refresh_stream", lambda *args: None)
    monkeypatch.setattr(runtime, "_refresh_basis_analysis", lambda *args: None)
    monkeypatch.setattr(runtime, "_refresh_equity_pressure", lambda *args: None)
    monkeypatch.setattr(runtime, "_evaluate_early_move", lambda *args: ({}, {}))

    def slow_evaluation(now, now_ns):
        wall[0] += 16_000_000_000
        mono[0] += 16_000_000_000
        assert runtime._last_refresh_ns is None
        assert list(runtime._active_refresh_cycles.values()) == [1_000_000_000]
        health = runtime._worker_health(True, False, None, None, {}, {}, {})
        assert health["active_refresh_phase"] == "EVALUATION"
        assert health["active_refresh_phase_age_ms"] == 16000

    monkeypatch.setattr(runtime, "_maybe_evaluate", slow_evaluation)
    monkeypatch.setattr(runtime, "snapshot", lambda: {})
    runtime.refresh_once()
    assert runtime._last_refresh_ns == wall[0]
    assert not runtime._active_refresh_cycles
    assert runtime._last_refresh_cycle_duration_ns == 16_000_000_000
    assert runtime._last_refresh_cycle_failed is False

    class Worker:
        def is_alive(self):
            return True

    runner = {"enabled": True, "initial_option_bootstrap_done": True}
    health = runtime._worker_health(True, False, Worker(), runtime._last_refresh_ns, {}, {}, runner)
    assert health["last_refresh_age_ms"] == 0
    assert health["last_refresh_cycle_duration_ms"] == 16000
    assert health["active_refresh_cycle_age_ms"] is None
    assert health["active_refresh_phase"] is None
    assert health["last_refresh_phase"] == "SNAPSHOT"
    runtime._active_refresh_cycles[object()] = 1_000_000_000
    health = runtime._worker_health(True, False, Worker(), None, {}, {}, runner)
    assert health["status"] == "DEGRADED"
    assert health["active_refresh_cycle_age_ms"] == 16000
    runtime._active_refresh_cycles.clear()
    monkeypatch.setattr(runtime, "_maybe_evaluate", lambda *args: (_ for _ in ()).throw(RuntimeError("failed")))
    with pytest.raises(RuntimeError, match="failed"):
        runtime.refresh_once()
    assert runtime._last_refresh_ns == wall[0]
    assert runtime._last_refresh_cycle_failed is True
    assert runtime._last_refresh_phase == "EVALUATION"
    assert not runtime._active_refresh_cycles
    assert not runtime._active_refresh_phases



def test_roster_handover_cache_failure_does_not_restart_retired_sampler(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module
    monkeypatch.setattr(runtime_module, "IVOneSecondSampler", FakeSampler)
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    rows = make_rows("NIFTY", "12NOV2026", 100, 10) + make_rows("NIFTY", "26NOV2026", 100, 10)
    spot = FakeSpotFeed()
    class Cache:
        fail = False
        def set_universe(self, stream_id, universe):
            if self.fail:
                raise RuntimeError("cache setup failed")
        def start(self):
            pass
        def stop(self):
            pass
        def snapshot(self):
            return {}
    cache = Cache()
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster(rows), spot_feed=spot,
        option_feed_factory=FakeOptionFeed, broker_iv_cache=cache, clock_datetime=lambda: now)
    stream = "NIFTY_WEEKLY"
    config = dict(CHAIN_CONFIGS)[stream]
    runtime._rows_by_stream[stream] = runtime._rows_for_symbol(rows, config.symbol)
    runtime._refresh_stream(stream, config, SpotSnapshot(100, 10_000_000_000), now)
    old = runtime._samplers[stream]
    feed = runtime._option_feeds[stream]
    assert old.started
    runtime._signals[stream] = {"signals_allowed": True}
    runtime._signals["BANKNIFTY_MONTHLY"] = {"signals_allowed": True}
    runtime._early_entry_alerts._last_results[stream] = {"state":"EARLY_ENTRY","signals_allowed":True}
    cache.fail = True
    runtime._refresh_stream(stream, config, SpotSnapshot(110, 11_000_000_000), now)
    assert feed.start_calls == 2
    assert not old.started
    assert stream not in runtime._samplers
    assert runtime._retired_sampler_handover[stream] is old
    assert not runtime._signals[stream]["signals_allowed"]
    assert runtime._signals["BANKNIFTY_MONTHLY"]["signals_allowed"]
    assert not runtime._early_entry_alerts._last_results[stream]["signals_allowed"]
    assert stream in runtime._blocked_streams
    cache.fail = False
    runtime._refresh_stream(stream, config, SpotSnapshot(110, 12_000_000_000), now)
    assert feed.start_calls == 2
    assert runtime._samplers[stream] is not old
    assert runtime._samplers[stream].inherited_from is old
    assert runtime._samplers[stream].started
    assert not old.started
    assert stream not in runtime._retired_sampler_handover
    assert stream not in runtime._blocked_streams


def test_runtime_off_retains_feeds_until_sampler_worker_quiesces():
    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: now)
    class Worker:
        alive = True
        def is_alive(self):
            return self.alive
    class StalledSampler:
        _thread = Worker()
        def stop(self):
            pass
        def snapshot(self):
            return {"status": "WAITING"}
    sampler = StalledSampler()
    feed = FakeOptionFeed("NIFTY_WEEKLY")
    feed.started = True
    runtime._started = True
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    runtime._option_feeds["NIFTY_WEEKLY"] = feed
    assert runtime.stop()["status"] == "STOPPING"
    assert runtime._samplers["NIFTY_WEEKLY"] is sampler
    assert feed.started
    sampler._thread.alive = False
    assert runtime.stop()["status"] == "STOPPED"
    assert not feed.started
    assert not runtime._samplers


def test_master_expiry_diagnostics_are_cached_but_roll_at_exchange_close(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module
    now = datetime(2026, 11, 26, 15, 29, tzinfo=IST)
    rows = tuple(make_rows("BANKNIFTY", "26NOV2026", 700, 100) + make_rows("BANKNIFTY", "31DEC2026", 700, 100))
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster(rows), spot_feed=FakeSpotFeed())
    cfg = dict(CHAIN_CONFIGS)["BANKNIFTY_MONTHLY"]
    original = runtime_module.choose_locked_expiry
    calls = []
    def choose(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(runtime_module, "choose_locked_expiry", choose)
    for _ in range(5):
        assert runtime._master_expiry("BANKNIFTY_MONTHLY", cfg, rows, now) == "2026-11-26"
    assert len(calls) == 1
    assert runtime._master_expiry("BANKNIFTY_MONTHLY", cfg, rows, now.replace(minute=30)) == "2026-12-31"
    assert len(calls) == 2


def test_expired_authoritative_roster_cannot_keep_previous_signal_after_close(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module
    from types import SimpleNamespace
    now = datetime(2026, 11, 26, 15, 30, tzinfo=IST)
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed(),
                                clock_datetime=lambda: now, clock_ns=lambda: 10_000_000_000)
    stream = "BANKNIFTY_MONTHLY"
    cfg = dict(CHAIN_CONFIGS)[stream]
    runtime._rows_by_stream[stream] = ()
    runtime._signals[stream] = {"signals_allowed":True}
    runtime._early_move[stream] = {"signals_allowed":True}
    runtime._early_entry_alerts._last_results[stream] = {"state":"EARLY_ENTRY","signals_allowed":True,"accepted_alerts":[{"event_id":1}]}
    monkeypatch.setattr(runtime_module, "resolve_shared_option_universe", lambda *args, **kw: SimpleNamespace(expiry="2026-11-26"))
    runtime._refresh_stream(stream,cfg,SpotSnapshot(700,9_000_000_000),now,
        shared_snapshot={"enabled":True,"initial_option_bootstrap_done":True,"option_descriptors":()})
    assert runtime._last_error[stream] == "SHARED_RUNNER_EXPIRY_ROLLOVER_PENDING"
    assert not runtime._signals[stream]["signals_allowed"]
    assert not runtime._early_move[stream]["signals_allowed"]
    assert not runtime._early_entry_alerts._last_results[stream]["signals_allowed"]


@pytest.mark.parametrize("stream_id,index,atm", [
    ("NIFTY_WEEKLY", "NIFTY", 100.0),
    ("BANKNIFTY_MONTHLY", "BANKNIFTY", 200.0),
])
def test_runtime_iv_flip_keeps_confirmed_side_across_neutral_observations(stream_id,index,atm):
    from app.scanner.iv_skew_flip.engine import OptionQuote

    now = datetime(2026, 11, 6, 10, 0, tzinfo=IST)
    now_ns = 10_000_000_000
    expiry = "2026-11-24"
    class Feed:
        diff = 0.0
        def latest_quotes(self):
            return (
                OptionQuote(index, expiry, atm, "CE", now_ns, 100, token="ce",
                            broker_iv=.20+self.diff/100, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
                OptionQuote(index, expiry, atm, "PE", now_ns, 100, token="pe",
                            broker_iv=.20, iv_source="ANGEL_ONE", iv_timestamp_ns=now_ns),
            )
    class Cache:
        def enrich_available(self, stream, quotes, now_ns=None):
            return tuple(quotes)
    class Sampler:
        def oi_reference(self, token, lookback_seconds=300):
            return None
    feed = Feed()
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed(),
        clock_ns=lambda: now_ns, clock_datetime=lambda: now, broker_iv_cache=Cache())
    runtime._option_feeds[stream_id] = feed
    runtime._samplers[stream_id] = Sampler()
    config = next(config for stream, config in CHAIN_CONFIGS if stream == stream_id)
    statuses = []
    directions = []
    for diff in (-.30, -.10, .05, .25, .30, .10, -.05, -.25):
        feed.diff = diff
        assert runtime._evaluate_symbol(stream_id, config, now, now_ns)
        flip = runtime._signals[stream_id]["strategies"][1]
        statuses.append(flip["status"])
        directions.append(flip["direction"])
    assert statuses == ["NEUTRAL","NEUTRAL","NEUTRAL","SIGNAL","NEUTRAL","NEUTRAL","NEUTRAL","SIGNAL"]
    assert directions[3] == "BULLISH" and directions[-1] == "BEARISH"


@pytest.mark.parametrize("missing_side,foreign_quote,should_evaluate", [
    ("outer", False, True),
    ("atm", False, False),
    ("outer", True, False),
])
def test_banknifty_partial_outer_leg_does_not_block_pair_local_alerts(
    missing_side, foreign_quote, should_evaluate,
):
    from types import SimpleNamespace
    from dataclasses import replace
    from app.scanner.iv_skew_flip.engine import OptionQuote

    now = datetime(2026, 12, 11, 12, 0, tzinfo=IST)
    now_ns = int(now.timestamp()) * 10**9
    expiry = "2026-12-29"
    atm = 64600.0
    contracts = tuple(SimpleNamespace(token=f"{strike}-{side}", expiry=expiry,
                                      strike=strike, option_type=side)
                      for strike in range(64100, 65200, 100) for side in ("CE","PE"))
    universe = SimpleNamespace(underlying="BANKNIFTY", expiry_type="MONTHLY",
                               expiry=expiry, atm_strike=atm, strike_step=100.0,
                               contracts=contracts)
    # A 30-second-old observation must remain available; only identity matters.
    all_quotes = tuple(OptionQuote("BANKNIFTY", expiry, c.strike, c.option_type,
                                  now_ns-30*10**9, 100, token=c.token)
                       for c in contracts)
    missing = 64100 if missing_side == "outer" else atm
    quotes = tuple(q for q in all_quotes if not (q.strike == missing and q.option_type == "PE"))
    if foreign_quote:
        quotes = (replace(quotes[0], token="WRONG"), *quotes[1:])
    feed = SimpleNamespace(resolved_universe=lambda: universe,
        latest_quotes=lambda: quotes, snapshot=lambda **kw: {
            "status":"LAST_KNOWN", "expected_contracts":22, "available_contracts":21})
    sampler = SimpleNamespace(configured_expiry=expiry,
        snapshot=lambda: {"status":"LIVE", "live_samples": all_quotes})
    class Alerts:
        def __init__(self):
            self.calls = []
        def evaluate(self, **kw):
            self.calls.append(kw)
        def watch(self, *args):
            pass
    spot_feed = FakeSpotFeed()
    spot_feed.prices["BANKNIFTY"] = SpotSnapshot(atm, now_ns)
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=spot_feed,
        clock_ns=lambda: now_ns, clock_datetime=lambda: now)
    runtime._option_feeds["BANKNIFTY_MONTHLY"] = feed
    runtime._samplers["BANKNIFTY_MONTHLY"] = sampler
    alerts = Alerts()
    runtime._early_entry_alerts = alerts
    runtime._evaluate_early_move(now_ns)
    view = runtime._early_move["BANKNIFTY_MONTHLY"]
    assert view["baseline_status"] == "WAITING_FOR_COMPLETE_OPTION_UNIVERSE"
    assert view["signals_allowed"] is False
    assert view["partial_native_alerts_evaluated"] is should_evaluate
    assert len(alerts.calls) == int(should_evaluate)
    if should_evaluate:
        assert alerts.calls[0]["underlying"] == "BANKNIFTY"
        samples = alerts.calls[0]["sampler_snapshot"]["live_samples"]
        assert len(samples) == 21 and all(q.token != "64100-PE" for q in samples)


def test_expedited_wakeup_coalesces_current_owners_and_rejects_retired_sampler():
    runtime=IVSkewFlipRuntime(instrument_master=FakeMaster([]),spot_feed=FakeSpotFeed())
    runtime._started=True
    owner,retired,other=object(),object(),object()
    runtime._samplers={"NIFTY_WEEKLY":owner,"BANKNIFTY_MONTHLY":other}
    runtime._request_alert_wakeup("NIFTY_WEEKLY",retired)
    assert not runtime._alert_wakeup.is_set()
    runtime._request_alert_wakeup("NIFTY_WEEKLY",owner)
    runtime._request_alert_wakeup("NIFTY_WEEKLY",owner)
    runtime._request_alert_wakeup("BANKNIFTY_MONTHLY",other)
    assert runtime._alert_wakeup.is_set()
    assert runtime._take_alert_wakeups()=={"NIFTY_WEEKLY":owner,"BANKNIFTY_MONTHLY":other}
    assert not runtime._alert_wakeup.is_set()
    runtime._stop.set()
    runtime._request_alert_wakeup("NIFTY_WEEKLY",owner)
    assert not runtime._alert_wakeup.is_set()


def test_future_trigger_uses_accepted_reference_changes_without_option_sampler_update():
    from types import SimpleNamespace
    from dataclasses import replace
    from app.market_data.contracts import MarketDataRecord, InstrumentType, InstrumentKey
    now = 1_800_000_000_000_000_000
    nifty = MarketDataRecord(InstrumentKey("NFO","NFO","101"),"NIFTYFUT",
        InstrumentType.FUTURE, now-90_000_000_000, exchange_timestamp_ns=now-90_000_000_000,
        underlying="NIFTY",expiry="2026-12-29",ltp=25000.,volume=100,bid=24999.,ask=25000.,bid_qty=50.,ask_qty=30.)
    bank = replace(nifty,instrument=InstrumentKey("NFO","NFO","102"),
                   symbol="BANKNIFTYFUT",underlying="BANKNIFTY")
    captured = [(nifty,bank),False]
    class State:
        def try_export_latest(self, keys):
            assert set(keys)=={"NFO:NFO:101","NFO:NFO:102"}
            return tuple(captured)
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]),spot_feed=FakeSpotFeed())
    runtime.shared_runner=SimpleNamespace(state=State())
    runtime._started=True
    runtime._future_contracts=(SimpleNamespace(token="101",underlying="NIFTY"),
                               SimpleNamespace(token="102",underlying="BANKNIFTY"))
    n,b=object(),object()
    runtime._samplers={"NIFTY_WEEKLY":n,"BANKNIFTY_MONTHLY":b}
    baseline=runtime._future_probe_markers()
    assert not runtime._queue_future_changes(baseline,baseline)
    # Same exchange timestamp: actual book/volume change is a new hint.
    captured[0]=(replace(nifty,volume=110,ask_qty=20.),bank)
    latest=runtime._future_probe_markers()
    assert runtime._queue_future_changes(baseline,latest)
    assert runtime._take_alert_wakeups()=={"NIFTY_WEEKLY":n}
    captured[1]=True
    assert runtime._future_probe_markers() is None
    assert not runtime._queue_future_changes(latest,None)
    runtime._stop.set()
    runtime._queue_future_changes(baseline,latest)
    assert runtime._take_alert_wakeups()=={}


def test_future_trigger_does_not_replay_regressed_or_rotated_marker():
    runtime=IVSkewFlipRuntime(instrument_master=FakeMaster([]),spot_feed=FakeSpotFeed())
    runtime._started=True
    runtime._samplers={"NIFTY_WEEKLY":object()}
    baseline={"NIFTY":("NFO:NFO:101","2026-12-29",100,1)}
    assert not runtime._queue_future_changes(baseline,{"NIFTY":("NFO:NFO:101","2026-12-29",99,2)})
    assert not runtime._queue_future_changes(baseline,{"NIFTY":("NFO:NFO:102","2027-01-26",101,2)})
    assert not runtime._alert_wakeup.is_set()


def test_expedited_alerts_run_on_non_expiry_day_after_refresh_stream(monkeypatch):
    import app.scanner.iv_skew_flip.runtime as runtime_module
    from types import SimpleNamespace

    trading_day = datetime(2026, 11, 23, 10, 0, tzinfo=IST)
    now_ns = int(trading_day.timestamp() * 1_000_000_000)
    nifty_rows = tuple(
        make_rows("NIFTY", "24NOV2026", 26000, 50)
        + make_rows("NIFTY", "26NOV2026", 26000, 50)
    )
    bank_rows = tuple(make_rows("BANKNIFTY", "26NOV2026", 58000, 100))
    runtime = IVSkewFlipRuntime(
        instrument_master=FakeMaster(nifty_rows + bank_rows),
        spot_feed=FakeSpotFeed(),
        clock_datetime=lambda: trading_day,
        clock_ns=lambda: now_ns,
    )
    runtime._started = True
    runner_status = {"enabled": True, "initial_option_bootstrap_done": True}
    runtime.shared_runner = SimpleNamespace(
        snapshot=lambda: runner_status,
        health_snapshot=lambda: runner_status,
    )

    evaluated = []
    monkeypatch.setattr(runtime, "_refresh_basis_analysis", lambda _ts: None)
    monkeypatch.setattr(
        runtime,
        "_evaluate_partial_native_alerts",
        lambda **kwargs: evaluated.append(kwargs["config"].symbol),
    )

    for stream_id, rows, atm in (
        ("NIFTY_WEEKLY", nifty_rows, 26000.0),
        ("BANKNIFTY_MONTHLY", bank_rows, 58000.0),
    ):
        cfg = dict(CHAIN_CONFIGS)[stream_id]
        runtime._rows_by_stream[stream_id] = rows
        universe = runtime_module.resolve_option_universe(
            rows, underlying=cfg.symbol, expiry_type=cfg.expiry_type,
            spot=atm, today=trading_day.date(),
            strike_count=runtime_module.LOCKED_OPTION_STRIKE_COUNTS[cfg.symbol],
        )
        runtime._option_feeds[stream_id] = SimpleNamespace(
            resolved_universe=lambda u=universe: u,
            attachment_matches=lambda _u: True,
            latest_quotes=lambda: (),
            snapshot=lambda **kwargs: {"expected_contracts": 2, "available_contracts": 2},
        )
        runtime._samplers[stream_id] = SimpleNamespace(start=lambda: None)
        runtime._universe_tokens[stream_id] = universe.tokens
        runtime._refresh_stream(stream_id, cfg, SpotSnapshot(atm, now_ns), trading_day)
        assert stream_id not in runtime._blocked_streams
        assert runtime._expiry_diagnostics[stream_id]["selection_date"] == "2026-11-23"
        expected_expiry = "2026-11-24" if stream_id == "NIFTY_WEEKLY" else "2026-11-26"
        assert runtime._expiry_diagnostics[stream_id]["selected_expiry"] == expected_expiry

    runtime._run_expedited_alerts(dict(runtime._samplers))
    assert evaluated == ["NIFTY", "BANKNIFTY"]


def test_native_iv_sampler_persists_nifty_weekly_and_banknifty_monthly_observations(tmp_path):
    from datetime import datetime
    from types import SimpleNamespace
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app.core.database import Base
    import app.models  # noqa: F401
    from app.models.iv_option_observation import IVOptionObservation
    from app.scanner.iv_skew_flip.broker_iv import AngelOneBrokerIVCache
    from app.scanner.iv_skew_flip.engine import OptionQuote
    from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler

    engine = create_engine(f"sqlite:///{tmp_path / 'iv_persist.sqlite3'}")
    Base.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine)
    now_ns = 1_795_425_000_000_000_000

    for stream_id, symbol, expiry, strike, spot_px, ce_tok, pe_tok in (
        ("NIFTY_WEEKLY", "NIFTY", "2026-11-24", 26000.0, 26010.0, "1001", "1002"),
        ("BANKNIFTY_MONTHLY", "BANKNIFTY", "2026-11-26", 58000.0, 58020.0, "2001", "2002"),
    ):
        contracts = (
            SimpleNamespace(strike=strike, option_type="CE", token=ce_tok),
            SimpleNamespace(strike=strike, option_type="PE", token=pe_tok),
        )
        universe = SimpleNamespace(underlying=symbol, expiry=expiry, contracts=contracts)
        expiry_label = "24NOV2026" if symbol == "NIFTY" else "26NOV2026"
        cache = AngelOneBrokerIVCache(
            client=SimpleNamespace(
                option_greeks=lambda *_a, **_kw: {
                    "status": True,
                    "data": [
                        {"expiry": expiry_label, "strikePrice": str(int(strike)), "optionType": "CE", "impliedVolatility": "14.25"},
                        {"expiry": expiry_label, "strikePrice": str(int(strike)), "optionType": "PE", "impliedVolatility": "15.10"},
                    ],
                }
            ),
            clock_ns=lambda: now_ns,
        )
        cache.set_universe(stream_id, universe)
        cache._fetch(stream_id, universe, cache._roster_generation[stream_id])

        quotes = (
            OptionQuote(underlying=symbol, expiry=expiry, strike=strike, option_type="CE", timestamp_ns=now_ns - 1_000_000_000, ltp=120.0, bid=119.5, ask=120.5, oi=50000, volume=1200, token=ce_tok),
            OptionQuote(underlying=symbol, expiry=expiry, strike=strike, option_type="PE", timestamp_ns=now_ns - 1_000_000_000, ltp=130.0, bid=129.5, ask=130.5, oi=52000, volume=1300, token=pe_tok),
        )
        cfg = dict(CHAIN_CONFIGS)[stream_id]
        quote_source = SimpleNamespace(_universe=universe, latest_quotes=lambda q=quotes: q)
        sampler = IVOneSecondSampler(
            quote_source=quote_source,
            spot_provider=lambda px=spot_px: SpotSnapshot(px, now_ns),
            config=cfg,
            clock_ns=lambda: now_ns,
            clock_datetime=lambda: datetime.fromtimestamp(now_ns / 1e9, tz=IST),
            history_session_factory=SessionLocal,
            quote_enricher=lambda q, ts, c=cache, sid=stream_id: c.enrich_available(sid, q, now_ns=ts),
        )
        sampler.sample_once()

    with SessionLocal() as db:
        rows = db.query(IVOptionObservation).order_by(IVOptionObservation.underlying, IVOptionObservation.option_type).all()
        assert len(rows) == 4
        assert {(r.underlying, r.expiry, r.option_type, r.iv_source) for r in rows} == {
            ("BANKNIFTY", "2026-11-26", "CE", "ANGEL_ONE"),
            ("BANKNIFTY", "2026-11-26", "PE", "ANGEL_ONE"),
            ("NIFTY", "2026-11-24", "CE", "ANGEL_ONE"),
            ("NIFTY", "2026-11-24", "PE", "ANGEL_ONE"),
        }
        assert all(
            r.iv is not None and r.iv_timestamp_ns == now_ns
            and r.oi is not None and r.volume is not None and r.bid is not None and r.ask is not None
            for r in rows
        )
    engine.dispose()


def test_expedited_native_dedupe_preserves_receipt_and_momentum_changes(monkeypatch):
    from dataclasses import replace
    from app.scanner.iv_skew_flip.sampler import OptionMetricSample
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed())
    runtime.shared_runner = object()
    runtime.research_capture = None
    calls = []
    monkeypatch.setattr(runtime._early_entry_alerts, "evaluate",
                        lambda **kwargs: calls.append(kwargs) or {})
    now = 1_800_000_000_000_000_000
    row = OptionMetricSample(token="ce", underlying="NIFTY", expiry="2026-11-12",
        strike=21950, option_type="CE", sampled_at_ns=now, source_timestamp_ns=now,
        spot_timestamp_ns=now, spot_price=21950, oi=100, mark=10, ltp=10, iv=12,
        iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE", iv_timestamp_ns=now)
    owner = object()
    def evaluate(value):
        runtime._evaluate_native_alert(expedited=True, underlying="NIFTY",
            sampler_snapshot={"status": "LIVE", "live_samples": (value,)},
            sampler=owner, expiry=row.expiry, now_ns=now, spot=SpotSnapshot(21950, now),
            futures_context=None)
    evaluate(row)
    evaluate(replace(row, sampled_at_ns=now+1))
    assert len(calls) == 1
    receipt = replace(row, native_iv_capture_digest="a"*64)
    evaluate(receipt)
    evaluate(receipt)
    evaluate(replace(receipt, iv_change_since_prev=0.1))
    evaluate(replace(receipt, iv_change_since_prev=0.1, iv_interval_seconds=30.0))
    assert len(calls) == 4


def test_expedited_busy_refresh_keeps_only_current_sampler_wakeup():
    from threading import Lock
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed())
    runtime._started = True
    owner = object()
    runtime._samplers = {"NIFTY_WEEKLY": owner, "BANKNIFTY_MONTHLY": object()}
    runtime._refresh_serial_lock = Lock()
    with runtime._refresh_serial_lock:
        runtime._run_expedited_alerts({"NIFTY_WEEKLY": owner, "BANKNIFTY_MONTHLY": object()})
    assert runtime._alert_wakeup.is_set()
    assert runtime._take_alert_wakeups() == {"NIFTY_WEEKLY": owner}
    assert not runtime._alert_wakeup.is_set()


def test_dead_worker_recovery_preserves_live_sender_and_attachment(monkeypatch):
    from threading import Thread, Event
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed())
    runtime._started = True
    release = Event()
    telegram = Thread(target=release.wait, daemon=True)
    telegram.start()
    runtime._telegram_thread = telegram
    sampler = object()
    runtime._samplers["NIFTY_WEEKLY"] = sampler
    monkeypatch.setattr(runtime, "_run", release.wait)
    try:
        assert runtime.recover_dead_workers()
        refresh = runtime._thread
        assert refresh.is_alive()
        assert runtime._telegram_thread is telegram
        assert runtime._samplers["NIFTY_WEEKLY"] is sampler
        assert runtime._worker_restarts == {"refresh": 1, "telegram": 0}
        assert not runtime.recover_dead_workers()
        runtime._stop.set()
        release.set()
        refresh.join(2)
        telegram.join(2)
        assert not runtime.recover_dead_workers()
    finally:
        release.set()
        telegram.join(2)
        if runtime._thread is not None:
            runtime._thread.join(2)


def test_dead_telegram_worker_recovery_preserves_refresh_and_rate_limit(monkeypatch):
    from threading import Thread, Event
    runtime = IVSkewFlipRuntime(instrument_master=FakeMaster([]), spot_feed=FakeSpotFeed())
    runtime._started = True
    release = Event()
    refresh = Thread(target=release.wait, daemon=True)
    refresh.start()
    runtime._thread = refresh
    runtime._telegram_pause_until_ns = 120000000000
    monkeypatch.setattr(runtime, "_run_telegram_notifications", release.wait)
    try:
        assert runtime.recover_dead_workers()
        assert runtime._thread is refresh
        assert runtime._telegram_thread.is_alive()
        assert runtime._telegram_pause_until_ns == 120000000000
        assert runtime._worker_restarts == {"refresh": 0, "telegram": 1}
        assert not runtime.recover_dead_workers()
    finally:
        release.set()
        refresh.join(2)
        if runtime._telegram_thread is not None:
            runtime._telegram_thread.join(2)
