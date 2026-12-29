from datetime import date, datetime as RealDateTime
from zoneinfo import ZoneInfo
import multiprocessing
import time
import pytest

import app.market_data.shared_index_market_data_runner as runner_module
from app.market_data.shared_index_market_data_runner import (
    SharedIndexMarketDataRunner, choose_locked_expiry,
    _pipeline_observability_snapshot,
)
from app.market_data.contracts import MarketDataRecord, InstrumentKey, InstrumentType, OptionType, NormalizedCallbackDisposition
from app.market_data.shared_index_event_transport import TransportAdmission
from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
)


class FrozenDateTime(RealDateTime):
    @classmethod
    def now(cls, tz=None):
        fixed = RealDateTime(2026, 11, 22, 12, 0)
        return fixed.replace(tzinfo=tz) if tz is not None else fixed


@pytest.fixture(autouse=True)
def freeze_runner_market_date(monkeypatch):
    monkeypatch.setattr(runner_module, "datetime", FrozenDateTime)


class FakeMaster:
    def __init__(self, rows):
        self.rows = rows
    def download(self, *, force=False):
        return self.rows
    def resolve_index_instrument(self, symbol, exchange="NSE"):
        return {"token": "99001" if symbol == "NIFTY" else "99002", "symbol": symbol}


class RunnerManager:
    def __init__(self):
        from app.market_data.registry import InstrumentRegistry
        self.registry = InstrumentRegistry()
        self.callbacks = {}
        self.resubscribe_calls = []
    def register_normalized_callback(self, consumer, callback):
        self.callbacks[consumer] = callback
    def subscribe(self, consumer, keys, mode=1):
        for key in keys:
            self.registry.subscribe(consumer, key, mode)
    def unsubscribe(self, consumer, keys=None):
        for key in list(keys or self.registry.active_keys()):
            self.registry.unsubscribe(consumer, key)
    def resubscribe(self, consumer, keys, mode=1):
        keys = list(keys)
        self.resubscribe_calls.append((consumer, tuple(keys), mode))
        self.unsubscribe(consumer, keys)
        self.subscribe(consumer, keys, mode)
        return tuple(item for item in self.registry.subscriptions() if consumer in item.consumers)
    def clear_consumer(self, consumer):
        self.registry.clear_consumer(consumer)
        self.callbacks.pop(consumer, None)
    def snapshot(self):
        return {"active_subscriptions": len(self.registry.subscriptions())}


def _wait_until(predicate, timeout=3.0):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


def _rows():
    expiries = {
        "NIFTY": ["19NOV2026", "26NOV2026", "03DEC2026", "10DEC2026"],
        "BANKNIFTY": ["24DEC2026", "27JAN2027", "24FEB2027"],
    }
    rows = []
    token = 1000
    for symbol, dates in expiries.items():
        for expiry in dates:
            base = 22000 if symbol == "NIFTY" else 48000
            step = 50
            for i in range(31):
                strike = base + (i - 15) * step
                for side in ("CE", "PE"):
                    rows.append({
                        "exch_seg": "NFO", "name": symbol, "instrumenttype": "OPTIDX",
                        "expiry": expiry, "strike": strike * 100,
                        "symbol": f"{symbol}{expiry}{strike}{side}", "token": str(token),
                        "lotsize": "25",
                    })
                    token += 1
    for symbol, expiries in {"NIFTY": ["26NOV2026", "24DEC2026"], "BANKNIFTY": ["24DEC2026", "27JAN2027"]}.items():
        for expiry in expiries:
            rows.append({
                "exch_seg": "NFO", "name": symbol, "instrumenttype": "FUTIDX",
                "expiry": expiry, "symbol": f"{symbol}{expiry}FUT", "token": str(token),
                "lotsize": "25",
            })
            token += 1
    return rows


def _locked_option_descriptors(rows):
    from app.market_data.common_strategy_feed import CommonStrategyMarketFeed

    selected_expiries = {"NIFTY": "26NOV2026", "BANKNIFTY": "24DEC2026"}
    expiry_types = {"NIFTY": "MONTHLY", "BANKNIFTY": "MONTHLY"}
    descriptors = []
    strike_windows = {"NIFTY": 13, "BANKNIFTY": 11}
    candidates = {name: [] for name in strike_windows}
    for row in rows:
        underlying = row.get("name")
        if row.get("instrumenttype") == "OPTIDX" and row.get("expiry") == selected_expiries.get(underlying):
            candidates[underlying].append(row)
    for underlying, candidate_rows in candidates.items():
        strikes = sorted({float(row["strike"]) / 100.0 for row in candidate_rows})
        width = strike_windows[underlying]
        if len(strikes) < width:
            raise AssertionError(f"test instrument master lacks {width} strikes for {underlying}")
        center = len(strikes) // 2
        first = center - width // 2
        selected_strikes = set(strikes[first:first + width])
        for row in candidate_rows:
            strike = float(row["strike"]) / 100.0
            if strike not in selected_strikes:
                continue
            descriptors.append(CommonStrategyMarketFeed.descriptor(
                exchange="NFO",
                token=row["token"],
                symbol=row["symbol"],
                instrument_type="option",
                segment="NFO",
                expiry=RealDateTime.strptime(row["expiry"], "%d%b%Y").date().isoformat(),
                strike=strike,
                option_type=row["symbol"][-2:],
                lot_size=int(row["lotsize"]),
                underlying=underlying,
                expiry_type=expiry_types[underlying],
            ))
    return tuple(descriptors)




def _synthetic_analytics_cpu_pressure(stop_event):
    """Consume CPU in a separate process to model an isolated analytics worker."""
    value = 1
    while not stop_event.is_set():
        value = (value * 1664525 + 1013904223) & 0xFFFFFFFF


def _bounded_analytics_cpu_pressure_handler(payload):
    """Real supervisor child workload used by the feed-isolation stress test."""
    duration = float(payload.get("duration_seconds", 0.0))
    deadline = time.monotonic() + duration
    value = 1
    iterations = 0
    while time.monotonic() < deadline:
        value = (value * 1664525 + 1013904223) & 0xFFFFFFFF
        iterations += 1
    return {"iterations": iterations, "checksum": value}


def test_nifty_chooses_front_expiry_and_banknifty_next_month_last_listed():
    rows = _rows()
    assert choose_locked_expiry(rows, "NIFTY", today=date(2026, 11, 20)) == "2026-11-26"
    assert choose_locked_expiry(rows, "BANKNIFTY", today=date(2026, 11, 22)) == "2026-12-24"
    assert SharedIndexMarketDataRunner.choose_nearest_future(rows, "NIFTY", today=date(2026, 11, 22))["expiry"] == "2026-11-26"
    assert SharedIndexMarketDataRunner.choose_nearest_future(rows, "BANKNIFTY", today=date(2026, 11, 22))["expiry"] == "2026-12-24"




def test_shared_runner_callback_admission_survives_real_analytics_supervisor_cpu_pressure():
    """The actual bounded analytics child must not own/block Shared Runner callbacks."""
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_bounded_analytics_cpu_pressure_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=4,
            result_capacity=4,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=0,
            max_payload_bytes=1024,
            max_result_bytes=1024,
            startup_timeout_seconds=5,
            shutdown_timeout_seconds=1,
        ),
    )
    try:
        assert supervisor.start()
        analytics_job_id = supervisor.submit({"duration_seconds": 3.0})
        assert analytics_job_id is not None
        latencies_ns = []
        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "99001"),
            symbol="NIFTY",
            instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(),
            ltp=22000.0,
            underlying="NIFTY",
        )
        for sequence in range(64):
            current = MarketDataRecord(
                instrument=record.instrument,
                symbol=record.symbol,
                instrument_type=record.instrument_type,
                timestamp_ns=record.timestamp_ns + sequence,
                ltp=record.ltp + sequence * 0.01,
                underlying=record.underlying,
            )
            started_ns = time.perf_counter_ns()
            runner._on_record(current)
            latencies_ns.append(time.perf_counter_ns() - started_ns)

        assert supervisor.snapshot()["worker_alive"] is True
        assert len(latencies_ns) == 64
        assert all(value >= 0 for value in latencies_ns)
        assert runner._event_transport.snapshot()["lanes"]["spot"]["accepted"] >= 64
        ordered = sorted(latencies_ns)
        p50 = ordered[len(ordered) // 2]
        p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
        p99 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))]
        # A deliberately generous guard catches accidental blocking, not host speed.
        assert p99 < 2_000_000_000
        assert p50 <= p95 <= p99
    finally:
        supervisor.stop(timeout=1)
        runner.stop()

def test_partial_start_failure_leaves_runner_stopped_and_cleans_subscriptions():
    # Instrument rows omit futures; spot registration occurs first and then fails.
    rows = [row for row in _rows() if row["instrumenttype"] != "FUTIDX"]
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    status = runner.start()
    assert status["enabled"] is False
    assert status["started_at"] is None
    assert status["last_error"] and "no active NFO FUTIDX contract" in status["last_error"]
    assert manager.registry.active_keys() == ()
    assert runner.snapshot()["lifecycle"]["spot_active"] is False
    assert runner.snapshot()["lifecycle"]["futures_active"] is False


def test_full_quote_recovery_snapshot_is_diagnostic_and_never_a_market_tick():
    rows = _rows()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows), manager=RunnerManager(),
    )
    assert runner.start(rows)["enabled"] is True
    runner.lifecycle.start_options(_locked_option_descriptors(rows))

    class FakeQuoteClient:
        def quote(self, exchange, symbol, token):
            assert exchange == "NFO"
            assert symbol
            return {
                "status": True,
                "data": {
                    "fetched": [{
                        "symbolToken": token,
                        "exchFeedTime": "2026-12-02 09:20:01",
                        "exchTradeTime": "2026-12-02 09:20:00",
                        "ltp": 123.45,
                        "tradeVolume": 1000,
                        "opnInterest": 500,
                        "depth": {"buy": [], "sell": []},
                    }],
                    "unfetched": [],
                },
            }

    try:
        runner._recovery_market_data_client = FakeQuoteClient()
        key = runner.lifecycle._option_keys[0]
        descriptor = runner.lifecycle.descriptor_for_key(key)
        before = len(runner.state.records_snapshot())
        snapshot = runner._snapshot_recovery_quote(descriptor)
        after = len(runner.state.records_snapshot())
        assert snapshot["status"] == "SNAPSHOT_RECEIVED"
        assert snapshot["source"] == "ANGEL_ONE_FULL_QUOTE_REST"
        assert snapshot["ltp"] == 123.45
        assert snapshot["volume"] == 1000
        assert snapshot["oi"] == 500
        assert snapshot["not_injected_as_tick"] is True
        assert before == after
    finally:
        runner.stop()


def test_instrument_recovery_resubscribes_only_the_exclusive_existing_owner():
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True
    runner.lifecycle.start_options(_locked_option_descriptors(rows))
    try:
        key = runner.lifecycle._option_keys[0]
        result = runner.lifecycle.resubscribe_instrument(key)
        assert result["instrument_key"] == key.value
        assert result["subscription_request_sent"] is True
        assert result["broker_acknowledgement_observed"] is False
        assert result["socket_owner_unchanged"] is True
        assert manager.resubscribe_calls == [
            (runner.lifecycle.OPTIONS_CONSUMER, (key,), 3)
        ]
    finally:
        runner.stop()


def test_instrument_recovery_refuses_to_resubscribe_a_shared_token_owner():
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True
    runner.lifecycle.start_options(_locked_option_descriptors(rows))
    try:
        key = runner.lifecycle._option_keys[0]
        manager.registry.subscribe("other-consumer", key, mode=3)
        with pytest.raises(RuntimeError, match="shared owners"):
            runner.lifecycle.resubscribe_instrument(key)
        assert manager.resubscribe_calls == []
    finally:
        runner.stop()


def test_future_rollover_rotates_to_new_listed_expiry_and_updates_state():
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    runner.start(rows)
    runner._futures_expiries = {"NIFTY": "2026-11-20", "BANKNIFTY": "2026-12-24"}
    rolled = runner._check_futures_rollover()
    assert rolled == ("NIFTY",)
    assert runner.snapshot()["futures_expiries"]["NIFTY"] == "2026-11-26"
    active_futures = [manager.registry.get(key) for key in manager.registry.active_keys()
                       if manager.registry.get(key).instrument_type == "future"]
    assert len(active_futures) == 2
    assert {d.expiry for d in active_futures} == {"2026-11-26", "2026-12-24"}
    assert runner.snapshot()["state"]["instrument_count"] == 0
    runner.stop()


def test_off_waits_for_admitted_observer_callback_then_clears_state():
    from threading import Event, Thread
    import time

    entered = Event()
    release = Event()
    stopped = Event()

    def observer(_record):
        entered.set()
        assert release.wait(timeout=3.0)

    rows = _rows()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows), manager=RunnerManager(), observe=observer,
    )
    assert runner.start(rows)["enabled"] is True
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=time.time_ns(),
        ltp=22000.0, underlying="NIFTY",
    )
    callback = Thread(target=runner._on_record, args=(record,))
    callback.start()
    assert entered.wait(timeout=1.0)

    off_result = {}
    off = Thread(target=lambda: (off_result.update(runner.stop()), stopped.set()))
    off.start()
    assert _wait_until(lambda: runner.readiness_snapshot()["enabled"] is False)
    # OFF has closed admission but cannot clear state until the accepted
    # callback has completed its ordered observer operation.
    assert not stopped.wait(timeout=0.1)
    assert runner._callbacks_inflight == 0
    assert runner._event_transport.snapshot()["lanes"]["spot"]["in_flight"] == 1

    release.set()
    callback.join(timeout=2.0)
    off.join(timeout=2.0)
    assert not callback.is_alive()
    assert not off.is_alive()
    assert stopped.is_set()
    assert off_result["enabled"] is False
    assert off_result["state"]["instrument_count"] == 0
    assert runner._callbacks_inflight == 0


def test_live_runner_bootstraps_spot_and_locked_option_windows_after_first_spot_tick():
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    status = runner.start()
    assert status["enabled"] is True
    assert len(manager.registry.active_keys()) == 4
    spot_consumer = runner.lifecycle.SPOT_CONSUMER
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=__import__("time").time_ns(),
        ltp=22000.0, underlying="NIFTY",
    ))
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99002"), symbol="BANKNIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=__import__("time").time_ns(),
        ltp=48000.0, underlying="BANKNIFTY",
    ))
    assert _wait_until(lambda: (
        len(manager.registry.active_keys()) == 52
        and runner.snapshot()["control_worker"]["processed_batches"] >= 1
        and runner.snapshot()["control_worker"]["in_flight"] is False
        and runner.snapshot()["control_worker"]["pending_records"] == 0
        and runner.snapshot()["state"]["instrument_count"] == 2
    ))
    assert runner.snapshot()["lifecycle"]["options_active"] is True
    assert runner.snapshot()["lifecycle"]["futures_active"] is True
    assert runner.snapshot()["futures_expiries"] == {"NIFTY": "2026-11-26", "BANKNIFTY": "2026-12-24"}
    option_descriptors = [manager.registry.get(key) for key in manager.registry.active_keys()
                         if manager.registry.get(key).instrument_type == "option"]
    nifty_strikes = sorted({d.strike for d in option_descriptors if d.underlying == "NIFTY"})
    bank_strikes = sorted({d.strike for d in option_descriptors if d.underlying == "BANKNIFTY"})
    assert len(nifty_strikes) == 13 and nifty_strikes[6] == 22000
    assert len(bank_strikes) == 11 and bank_strikes[5] == 48000
    assert runner.snapshot()["state"]["fresh_count"] == 2
    assert runner.snapshot()["live_data_ready"] is False
    futures_consumer = runner.lifecycle.FUTURES_CONSUMER
    for key in manager.registry.active_keys():
        descriptor = manager.registry.get(key)
        if descriptor.instrument_type != "future":
            continue
        manager.callbacks[futures_consumer](MarketDataRecord(
            instrument=key, symbol=descriptor.symbol, instrument_type=InstrumentType.FUTURE,
            timestamp_ns=__import__("time").time_ns(), ltp=22000.0, bid=21999.5, ask=22000.5,
            bid_qty=10, ask_qty=12, volume=1000, oi=8888,
            underlying=descriptor.underlying, expiry=descriptor.expiry, lot_size=descriptor.lot_size,
        ))
    option_consumer = runner.lifecycle.OPTIONS_CONSUMER
    for key in manager.registry.active_keys():
        descriptor = manager.registry.get(key)
        if descriptor.instrument_type != "option":
            continue
        manager.callbacks[option_consumer](MarketDataRecord(
            instrument=key, symbol=descriptor.symbol, instrument_type=InstrumentType.OPTION,
            timestamp_ns=__import__("time").time_ns(), ltp=100.0, bid=99.5, ask=100.5,
            bid_qty=10, ask_qty=12, volume=1000, oi=500,
            underlying=descriptor.underlying, expiry=descriptor.expiry,
            strike=descriptor.strike, option_type=OptionType(descriptor.option_type),
            lot_size=descriptor.lot_size,
        ))
    assert _wait_until(lambda: runner.snapshot()["state"]["instrument_count"] == 52)
    snap = runner.snapshot()
    assert snap["state"]["instrument_count"] == 52
    assert snap["live_data_ready"] is True
    assert len(snap["records"]) == 52
    assert all(row["feed_age_seconds"] >= 0 and row["fresh"] for row in snap["records"])
    assert snap["universe_coverage"]["complete"] is True
    assert snap["universe_coverage"]["counts"] == {"index": 2, "future": 2, "option": 48}
    assert snap["universe_coverage"]["per_underlying"]["NIFTY"] == {
        "index": 1, "future": 1, "option": 26, "CE": 13, "PE": 13,
    }
    assert snap["universe_coverage"]["per_underlying"]["BANKNIFTY"] == {
        "index": 1, "future": 1, "option": 22, "CE": 11, "PE": 11,
    }
    assert snap["all_records_fresh"] is True
    # A same-sized or partial state must not pass readiness if its contract
    # composition is incomplete. Retain only spot and futures records.
    non_option_keys = tuple(
        key for key in runner.lifecycle.active_keys()
        if manager.registry.get(key).instrument_type != "option"
    )
    runner.state.retain_instruments(non_option_keys)
    partial = runner.snapshot()
    assert partial["universe_coverage"]["complete"] is False
    assert partial["live_data_ready"] is False
    assert partial["universe_coverage"]["counts"]["option"] == 0
    futures_rows = [row for row in snap["records"] if row["instrument_type"] == "future"]
    assert len(futures_rows) == 2
    assert all(row["oi"] == 8888 and row["volume"] == 1000 for row in futures_rows)
    assert {row["expiry"] for row in futures_rows} == {"2026-11-26", "2026-12-24"}
    option_rows = [row for row in snap["records"] if row["instrument_type"] == "option"]
    assert len(option_rows) == 48
    assert all(row["volume"] == 1000 and row["oi"] == 500 for row in option_rows)
    assert all("volume_delta_1s" in row and "oi_delta_1s" in row for row in option_rows)
    assert snap["derived_iv_model"]["volume_source"] == "broker_day_volume"
    assert snap["derived_iv_model"]["oi_source"] == "broker_open_interest"
    runner.stop()
    assert manager.registry.active_keys() == ()
    assert runner.snapshot()["state"]["instrument_count"] == 0
    assert runner.snapshot()["live_data_ready"] is False


def test_instrument_master_refresh_publishes_complete_snapshot_without_tick_blocking():
    from threading import Event
    class RefreshMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.refresh_done = Event()
        def download(self, *, force=False):
            if force:
                if not any(str(row.get("token")) == "999999" for row in self.rows):
                    self.rows = self.rows + [{
                        "exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "FUTIDX",
                        "expiry": "31DEC2026", "symbol": "NIFTY31DECFUT", "token": "999999",
                        "lotsize": "25",
                    }]
                self.refresh_done.set()
            return self.rows
    rows = _rows()
    master = RefreshMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    runner.start(rows)
    runner._master_refresh_interval_seconds = 0
    runner._master_refresh_retry_delay_seconds = 0
    assert runner._schedule_master_refresh() is True
    assert master.refresh_done.wait(timeout=2)
    # Wait for worker to publish its snapshot.
    import time
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(runner._rows) == len(rows) + 1
    assert runner._master_refresh_error is None
    runner.stop()


def test_failed_instrument_master_refresh_preserves_last_good_rows():
    from threading import Event
    class FailingMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.done = Event()
        def download(self, *, force=False):
            if force:
                self.done.set()
                raise RuntimeError("network unavailable")
            return self.rows
    rows = _rows()
    master = FailingMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    runner.start(rows)
    original = runner._rows
    runner._master_refresh_interval_seconds = 0
    runner._master_refresh_retry_delay_seconds = 0
    assert runner._schedule_master_refresh() is True
    assert master.done.wait(timeout=2)
    import time
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._rows is original
    assert "network unavailable" in runner._master_refresh_error
    runner.stop()


def test_refresh_started_before_off_cannot_publish_after_off():
    from threading import Event
    import time
    class BlockingMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.started = Event()
            self.release = Event()
        def download(self, *, force=False):
            if force:
                self.started.set()
                assert self.release.wait(timeout=2)
                return self.rows + [{
                    "exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "FUTIDX",
                    "expiry": "31DEC2026", "symbol": "NIFTY31DECFUT", "token": "999998",
                    "lotsize": "25",
                }]
            return self.rows
    rows = _rows()
    master = BlockingMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    runner.start(rows)
    original_rows = runner._rows
    runner._master_refresh_interval_seconds = 0
    runner._master_refresh_retry_delay_seconds = 0
    assert runner._schedule_master_refresh()
    assert master.started.wait(timeout=2)
    runner.stop()
    master.release.set()
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._running is False
    assert runner._rows is original_rows
    assert runner.snapshot()["state"]["instrument_count"] == 0


def test_external_pending_rotation_flush_syncs_state_and_retired_cache():
    from app.market_data.shared_cache import get_shared_market_data_cache
    import time

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    runner.start(rows)
    old_key = InstrumentKey("NFO", "NFO", "old-contract")
    new_key = InstrumentKey("NFO", "NFO", "new-contract")
    runner.state.retain_instruments([old_key])
    record = MarketDataRecord(
        instrument=old_key, symbol="OLD", instrument_type=InstrumentType.FUTURE,
        timestamp_ns=time.time_ns(), ltp=100.0, underlying="NIFTY",
        expiry="2026-11-26",
    )
    assert runner.state.on_record(record)
    assert get_shared_market_data_cache().get(old_key.value) is not None

    # Simulate a completed rotation from the pending-flush path (not a tick callback).
    runner.lifecycle.active_keys = lambda: (new_key,)
    runner.rotation.flush_due = lambda: ("NIFTY",)
    assert runner.flush_rotations() == ("NIFTY",)
    assert runner.state.latest(old_key.value) is None
    assert get_shared_market_data_cache().get(old_key.value) is None
    runner.stop()



def test_blocked_start_cannot_resurrect_runner_after_off_epoch():
    from threading import Event, Thread
    class BlockingMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.started = Event()
            self.release = Event()
        def download(self, *, force=False):
            self.started.set()
            assert self.release.wait(timeout=3)
            return self.rows
    rows = _rows()
    master = BlockingMaster(rows)
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=manager)
    start_result = []
    thread = Thread(target=lambda: start_result.append(runner.start()), daemon=True)
    thread.start()
    assert master.started.wait(timeout=2)
    runner.stop()
    master.release.set()
    thread.join(timeout=3)
    assert not thread.is_alive()
    assert runner._running is False
    assert manager.registry.active_keys() == ()
    assert runner.snapshot()["enabled"] is False



def test_new_on_waits_for_previous_off_subscription_teardown():
    from threading import Event, Thread
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True

    # Replace clear_consumer (the runner's teardown path) with a controlled
    # pause during the old OFF barrier.
    original_clear_consumer = manager.clear_consumer
    entered, release = Event(), Event()
    def blocked_clear_consumer(consumer):
        if consumer == runner.lifecycle.FUTURES_CONSUMER and not release.is_set():
            entered.set()
            assert release.wait(timeout=3)
        return original_clear_consumer(consumer)
    manager.clear_consumer = blocked_clear_consumer

    stopped = []
    off_thread = Thread(target=lambda: stopped.append(runner.stop()), daemon=True)
    off_thread.start()
    assert entered.wait(timeout=2)

    started = []
    on_thread = Thread(target=lambda: started.append(runner.start(rows)), daemon=True)
    on_thread.start()
    release.set()
    off_thread.join(timeout=3)
    on_thread.join(timeout=3)

    assert not off_thread.is_alive() and not on_thread.is_alive()
    assert stopped and stopped[0]["enabled"] is False
    assert started and started[0]["enabled"] is True
    assert len(manager.registry.active_keys()) == 4
    assert runner.snapshot()["enabled"] is True
    runner.stop()



def test_stale_master_refresh_failure_cannot_pollute_restarted_runner_epoch():
    from threading import Event, Thread, enumerate as enumerate_threads
    import time

    class OldRefreshFailsAfterRestartMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.refresh_started = Event()
            self.release_refresh = Event()
        def download(self, *, force=False):
            if force:
                self.refresh_started.set()
                assert self.release_refresh.wait(timeout=3)
                raise RuntimeError("old refresh failed")
            return self.rows

    rows = _rows()
    master = OldRefreshFailsAfterRestartMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    runner._master_refresh_interval_seconds = 0
    runner._master_refresh_retry_delay_seconds = 0
    assert runner._schedule_master_refresh() is True
    assert master.refresh_started.wait(timeout=2)

    runner.stop()
    assert runner.start(rows)["enabled"] is True
    master.release_refresh.set()
    deadline = time.monotonic() + 2
    while any(t.name == "shared-index-master-refresh" for t in enumerate_threads()) and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._running is True
    assert runner._master_refresh_error is None
    runner.stop()



def test_strategy_universe_snapshot_is_read_only_and_lock_consistent():
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    runner.start()

    waiting = runner.strategy_universe_snapshot()
    assert waiting["enabled"] is True
    assert waiting["initial_option_bootstrap_done"] is False
    assert waiting["active_descriptors"] == {}
    assert waiting["option_descriptors"] == ()

    spot_consumer = runner.lifecycle.SPOT_CONSUMER
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=__import__("time").time_ns(),
        ltp=22000.0, underlying="NIFTY",
    ))
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99002"), symbol="BANKNIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=__import__("time").time_ns(),
        ltp=48000.0, underlying="BANKNIFTY",
    ))
    assert _wait_until(lambda: runner._bootstrap_options_done and len(manager.registry.active_keys()) == 52)

    snapshot = runner.strategy_universe_snapshot()
    active_keys = {key.value for key in runner.lifecycle.active_keys()}
    assert snapshot["enabled"] is True
    assert snapshot["initial_option_bootstrap_done"] is True
    assert set(snapshot["active_descriptors"]) == active_keys
    assert len(snapshot["active_descriptors"]) == 52
    assert len(snapshot["option_descriptors"]) == 48
    assert sum(item.underlying == "NIFTY" for item in snapshot["option_descriptors"]) == 26
    assert sum(item.underlying == "BANKNIFTY" for item in snapshot["option_descriptors"]) == 22
    assert {item.instrument_type for item in snapshot["option_descriptors"]} == {"option"}
    assert snapshot["latest_spots"]["NIFTY"]["price"] == 22000.0
    assert snapshot["latest_spots"]["BANKNIFTY"]["price"] == 48000.0
    assert snapshot["latest_spots"]["NIFTY"]["fresh"] is True
    assert snapshot["latest_spots"]["BANKNIFTY"]["fresh"] is True

    # Lightweight projection guards must read the same authoritative roster
    # and generation without walking the core quote/state snapshot.
    original_spot_records = runner._spot_records_snapshot
    def unexpected_spot_read():
        raise AssertionError("option-roster-only reader must not read spot state")
    runner._spot_records_snapshot = unexpected_spot_read
    try:
        roster = runner.strategy_option_roster_snapshot()
        assert roster == {key: snapshot[key] for key in (
            "enabled", "initial_option_bootstrap_done", "run_generation", "option_descriptors")}
    finally:
        runner._spot_records_snapshot = original_spot_records

    runner.stop()
    stopped = runner.strategy_universe_snapshot()
    assert stopped["enabled"] is False
    assert stopped["active_descriptors"] == {}
    assert stopped["option_descriptors"] == ()


def test_readiness_snapshot_is_lock_only_and_reports_lifecycle_flags():
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=RunnerManager())
    runner._running = True
    runner._bootstrap_options_done = True
    assert runner.readiness_snapshot() == {
        "enabled": True,
        "initial_option_bootstrap_done": True,
    }
    runner._running = False
    assert runner.readiness_snapshot()["enabled"] is False


def test_futures_rollover_selection_is_cached_for_market_date(monkeypatch):
    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    runner._rows = tuple(rows)
    runner._futures_expiries = {"NIFTY": "2026-11-26", "BANKNIFTY": "2026-12-24"}
    calls = []
    original = runner.choose_nearest_future
    def counted(rows_arg, underlying, *, today=None):
        calls.append(underlying)
        return original(rows_arg, underlying, today=today)
    monkeypatch.setattr(runner, "choose_nearest_future", counted)
    assert runner._check_futures_rollover() == ()
    assert runner._check_futures_rollover() == ()
    assert calls == ["NIFTY", "BANKNIFTY"]


def test_futures_rollover_is_serialized_with_runner_stop():
    from threading import Event, Thread
    import time

    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True

    selected_entered, release_selection = Event(), Event()
    original_select = runner.choose_nearest_future
    def blocked_selection(rows, underlying, *, today=None):
        selected_entered.set()
        assert release_selection.wait(timeout=3)
        return original_select(rows, underlying, today=today)
    runner.choose_nearest_future = blocked_selection
    runner._futures_expiries = {}  # force a replacement-selection path for the race
    runner._futures_selection_date = None  # force a cache miss so selection remains in-flight

    rollover_done, stop_done = Event(), Event()
    rollover_thread = Thread(target=lambda: (runner._check_futures_rollover(), rollover_done.set()), daemon=True)
    rollover_thread.start()
    assert selected_entered.wait(timeout=2)
    stop_thread = Thread(target=lambda: (runner.stop(), stop_done.set()), daemon=True)
    stop_thread.start()
    time.sleep(0.05)
    assert not stop_done.is_set(), "OFF must wait for in-flight rollover to finish"
    release_selection.set()
    rollover_thread.join(timeout=3)
    stop_thread.join(timeout=3)
    assert rollover_done.is_set() and stop_done.is_set()
    assert runner.snapshot()["enabled"] is False
    assert manager.registry.active_keys() == ()



def test_stale_option_bootstrap_cannot_subscribe_after_runner_restart(monkeypatch):
    from threading import Event, Thread
    import time
    import app.market_data.shared_index_market_data_runner as runner_module

    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True
    original_select = runner_module.select_locked_index_options
    old_entered, release_old = Event(), Event()
    call_count = {"n": 0}
    def delayed_old_select(*args, **kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            old_entered.set()
            assert release_old.wait(timeout=3)
        return original_select(*args, **kwargs)
    monkeypatch.setattr(runner_module, "select_locked_index_options", delayed_old_select)

    def set_spots():
        now_ns = time.time_ns()
        runner._spot_records = {
            "NIFTY": MarketDataRecord(instrument=InstrumentKey("NSE", "NSE", "99001"),
                symbol="NIFTY", instrument_type=InstrumentType.INDEX, timestamp_ns=now_ns,
                ltp=22000.0, underlying="NIFTY"),
            "BANKNIFTY": MarketDataRecord(instrument=InstrumentKey("NSE", "NSE", "99002"),
                symbol="BANKNIFTY", instrument_type=InstrumentType.INDEX, timestamp_ns=now_ns,
                ltp=48000.0, underlying="BANKNIFTY"),
        }
    set_spots()
    old_thread = Thread(target=runner._bootstrap_options, daemon=True)
    old_thread.start()
    assert old_entered.wait(timeout=2)

    runner.stop()
    assert runner.start(rows)["enabled"] is True
    set_spots()
    assert runner._bootstrap_options() is True
    active_new_epoch = set(runner.lifecycle._option_keys)
    assert len(active_new_epoch) == 48

    release_old.set()
    old_thread.join(timeout=3)
    assert not old_thread.is_alive()
    assert set(runner.lifecycle._option_keys) == active_new_epoch
    runner.stop()



def test_concurrent_nifty_bank_option_rotations_are_serialized_and_atomic(monkeypatch):
    from threading import Event, Thread
    import time
    import app.market_data.shared_index_option_rotation_controller as rotation_module

    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True
    spot_consumer = runner.lifecycle.SPOT_CONSUMER
    now = time.time_ns()
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=now, ltp=22000.0,
        underlying="NIFTY"))
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99002"), symbol="BANKNIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=time.time_ns(), ltp=48000.0,
        underlying="BANKNIFTY"))
    assert _wait_until(lambda: (
        len(runner.lifecycle._option_keys) == 48
        and runner.snapshot()["control_worker"]["processed_batches"] >= 1
        and runner.snapshot()["control_worker"]["in_flight"] is False
        and runner.snapshot()["control_worker"]["pending_records"] == 0
    ))

    original_select = rotation_module.select_locked_index_options
    first_entered, release_first, second_entered = Event(), Event(), Event()
    call = {"count": 0}
    def blocking_select(*args, **kwargs):
        call["count"] += 1
        if call["count"] == 1:
            first_entered.set()
            assert release_first.wait(timeout=3)
        else:
            second_entered.set()
        return original_select(*args, **kwargs)
    monkeypatch.setattr(rotation_module, "select_locked_index_options", blocking_select)

    first_done, second_done = Event(), Event()
    first = Thread(target=lambda: (runner.rotation._rotate("NIFTY", 22075.0), first_done.set()), daemon=True)
    second = Thread(target=lambda: (runner.rotation._rotate("BANKNIFTY", 48125.0), second_done.set()), daemon=True)
    first.start()
    assert first_entered.wait(timeout=2)
    second.start()
    time.sleep(0.05)
    assert not second_entered.is_set(), "second rotation must wait for the controller lock"
    assert not second_done.is_set(), "rotation cannot interleave lifecycle subscribe/remove"
    release_first.set()
    first.join(timeout=3)
    second.join(timeout=3)
    assert first_done.is_set() and second_done.is_set()
    active = tuple(runner.lifecycle._option_keys)
    descriptors = [manager.registry.get(key) for key in active]
    assert len(active) == 48
    assert len({descriptor.key for descriptor in descriptors}) == 48
    assert {descriptor.underlying for descriptor in descriptors} == {"NIFTY", "BANKNIFTY"}
    assert len([d for d in descriptors if d.underlying == "NIFTY"]) == 26
    assert len([d for d in descriptors if d.underlying == "BANKNIFTY"]) == 22
    assert set(manager.registry.active_keys()) == set(runner.lifecycle.active_keys())
    runner.stop()

def test_successful_futures_rollover_clears_only_rollover_error():
    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True
    runner._futures_expiries = {"NIFTY": "2026-11-20", "BANKNIFTY": "2026-12-24"}
    original_rotate = runner.lifecycle.rotate_futures
    attempts = {"count": 0}

    def fail_once(descriptors):
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("simulated partial transport failure")
        return original_rotate(descriptors)

    runner.lifecycle.rotate_futures = fail_once
    assert runner._check_futures_rollover() == ()
    assert runner.snapshot()["last_error"].startswith("Futures rollover:")
    assert runner._check_futures_rollover() == ("NIFTY",)
    assert runner.snapshot()["last_error"] is None
    assert runner.snapshot()["futures_expiries"]["NIFTY"] == "2026-11-26"
    runner.stop()


def test_failed_master_refresh_uses_short_retry_backoff_not_daily_interval():
    from threading import Event
    import time


    class FailingRefreshMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.failed = Event()
        def download(self, *, force=False):
            if force:
                self.failed.set()
                raise RuntimeError("temporary master outage")
            return self.rows


    rows = _rows()
    master = FailingRefreshMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    runner._master_refresh_interval_seconds = 24 * 60 * 60.0
    runner._master_refresh_retry_delay_seconds = 60.0
    runner._bootstrap_options_done = True
    # Simulate a completed 24-hour cadence; monotonic zero is not necessarily
    # older than a day on fresh CI runners.
    runner._master_refresh_started_at = time.monotonic() - runner._master_refresh_interval_seconds - 1.0
    assert runner._schedule_master_refresh() is True
    assert master.failed.wait(timeout=2)
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._master_refresh_inflight is False
    assert "temporary master outage" in runner._master_refresh_error
    # A failed attempt must not be throttled for the normal 24-hour cadence,
    # but must also avoid retrying on every live spot tick.
    assert runner._schedule_master_refresh() is False
    runner.stop()


def test_master_refresh_is_scheduled_even_when_option_bootstrap_is_incomplete():
    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    scheduled = []
    runner._schedule_master_refresh = lambda: scheduled.append(True) or True
    runner._bootstrap_options = lambda: False

    runner._on_record(MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"),
        symbol="NIFTY", instrument_type=InstrumentType.INDEX,
        timestamp_ns=__import__("time").time_ns(), ltp=22000.0,
        underlying="NIFTY",
    ))

    assert _wait_until(lambda: scheduled == [True] and (
        runner.snapshot()["control_worker"]["in_flight"] is False
        and runner.snapshot()["control_worker"]["pending_records"] == 0
    ))
    assert runner._bootstrap_options_done is False
    runner.stop()


def test_normalized_callback_returns_without_waiting_for_state_or_journal(monkeypatch):
    from threading import Event
    import time

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    entered, release = Event(), Event()

    def blocked_state(_record):
        entered.set()
        release.wait(2.0)
        return True

    monkeypatch.setattr(runner.state, "on_record", blocked_state)
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "900001"),
        symbol="NIFTY-FUT", instrument_type=InstrumentType.FUTURE,
        timestamp_ns=time.time_ns(), ltp=22000.0, underlying="NIFTY",
    )
    try:
        started = time.monotonic()
        runner._on_record(record)
        callback_elapsed = time.monotonic() - started
        assert entered.wait(1.0)
        assert callback_elapsed < 0.1
        lane = runner.health_snapshot()["event_transport"]["lanes"]["futures"]
        assert lane["queue_capacity"] == 2048
        assert lane["status"] == "RUNNING"
    finally:
        release.set()
        runner.stop()


def test_incomplete_option_bootstrap_uses_short_master_refresh_cadence():
    from threading import Event
    import time

    class CountingMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.refresh_event = Event()
        def download(self, *, force=False):
            if force:
                self.refresh_event.set()
            return self.rows

    rows = _rows()
    master = CountingMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    runner._bootstrap_options_done = False
    runner._master_refresh_interval_seconds = 24 * 60 * 60.0
    runner._master_refresh_retry_delay_seconds = 60.0
    runner._master_refresh_started_at = time.monotonic() - 61.0
    assert runner._schedule_master_refresh() is True
    assert master.refresh_event.wait(timeout=2)
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._master_refresh_error is None
    assert runner._master_last_refresh_at is not None
    runner.stop()


def test_partial_master_refresh_is_rejected_and_last_good_rows_preserved():
    from threading import Event
    import time

    class PartialMaster(FakeMaster):
        def __init__(self, rows):
            super().__init__(rows)
            self.refresh_event = Event()
        def download(self, *, force=False):
            if force:
                self.refresh_event.set()
                return [row for row in self.rows if row.get("instrumenttype") != "FUTIDX"]
            return self.rows

    rows = _rows()
    master = PartialMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    original_rows = runner._rows
    runner._master_refresh_started_at = time.monotonic() - runner._master_refresh_interval_seconds - 1
    assert runner._schedule_master_refresh() is True
    assert master.refresh_event.wait(timeout=2)
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._rows is original_rows
    assert runner._master_refresh_error is not None
    assert "FUTIDX" in runner._master_refresh_error or "LookupError" in runner._master_refresh_error
    runner.stop()


def test_real_common_manager_keeps_locked_runner_on_exactly_three_socket_lanes():
    from app.market_data.common_websocket import CommonWebSocketManager

    class Socket:
        def __init__(self):
            self.connected = False
            self.connecting = False
            self.closed = False
        def connect(self, **_kwargs):
            self.connected = True
            self.connecting = False
        def subscribe_groups(self, _groups, mode=None):
            return None
        def unsubscribe_groups(self, _groups):
            return None
        def close(self):
            self.closed = True
            self.connected = False

    rows = _rows()
    manager = CommonWebSocketManager(socket_factory=Socket)
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows),
        manager=manager,
    )
    try:
        started = runner.start(rows)
        assert started["enabled"] is True

        # Spot + futures startup must reserve exactly the three physical lanes;
        # the first spot ticks then attach both option families without creating
        # another socket or allowing a fourth lane.
        initial_snapshot = manager.snapshot()
        assert initial_snapshot["socket_groups"] == 3
        assert initial_snapshot["required_socket_groups"] == ["3:0", "3:1", "3:2"]
        spot_callback = manager._record_callbacks[runner.lifecycle.SPOT_CONSUMER]
        import time
        spot_callback(MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "99001"),
            symbol="NIFTY", instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(), ltp=22000.0, underlying="NIFTY",
        ))
        spot_callback(MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "99002"),
            symbol="BANKNIFTY", instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(), ltp=48000.0, underlying="BANKNIFTY",
        ))

        # Normalized callbacks now enqueue; wait for the runner's control-plane
        # bootstrap before asserting the option subscription roster.
        assert _wait_until(lambda: runner.health_snapshot()["initial_option_bootstrap_done"])
        snapshot = manager.snapshot()
        assert snapshot["socket_groups"] == 3
        assert snapshot["required_socket_groups"] == ["3:0", "3:1", "3:2"]
        assert snapshot["required_socket_group_count"] == 3
        assert snapshot["missing_socket_groups"] == []
        assignments = manager._shard_assignments[3]
        roster_rows = snapshot["subscription_roster"]
        roster = {
            (row["instrument_type"], row["underlying"]): row["socket_group"]
            for row in roster_rows
        }
        assert assignments[(1, "99001")] == 0
        assert assignments[(1, "99002")] == 1
        assert roster[("index", "NIFTY")] == "3:0"
        assert roster[("index", "BANKNIFTY")] == "3:1"
        assert all(
            row["socket_group"] == "3:0"
            for row in manager.snapshot()["subscription_roster"]
            if row["instrument_type"] == "option" and row["underlying"] == "NIFTY"
        )
        assert all(
            row["socket_group"] == "3:1"
            for row in manager.snapshot()["subscription_roster"]
            if row["instrument_type"] == "option" and row["underlying"] == "BANKNIFTY"
        )
        futures_rows = [row for row in roster_rows if row["instrument_type"] == "future"]
        assert len(futures_rows) == 2
        assert {row["underlying"] for row in futures_rows} == {"NIFTY", "BANKNIFTY"}
        assert all(row["socket_group"] == "3:2" for row in futures_rows)
        # Lane 2 is futures-only; no spot or option may leak into that socket.
        assert all(
            row["instrument_type"] == "future"
            for row in roster_rows if row["socket_group"] == "3:2"
        )
        assert {row["socket_group"] for row in roster_rows} == {"3:0", "3:1", "3:2"}
        assert snapshot["max_socket_sessions"] == 3
    finally:
        runner.stop()
        manager.close()


def test_master_refresh_worker_start_failure_releases_retry_admission(monkeypatch):
    import time
    rows = _rows()
    master = FakeMaster(rows)
    runner = SharedIndexMarketDataRunner(instrument_master=master, manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    runner._master_refresh_interval_seconds = 0
    runner._master_refresh_retry_delay_seconds = 0
    original_thread = runner_module.Thread

    class BrokenThread:
        def __init__(self, *args, **kwargs):
            self.name = kwargs.get("name", "broken-master-refresh")

        def start(self):
            raise RuntimeError("thread quota exhausted")

    monkeypatch.setattr(runner_module, "Thread", BrokenThread)
    assert runner._schedule_master_refresh() is False
    assert runner._master_refresh_inflight is False
    assert runner._master_refresh_generation is None
    assert "master refresh worker start failed" in runner._master_refresh_error

    # Restoring thread creation must allow the exact same runner to retry.
    monkeypatch.setattr(runner_module, "Thread", original_thread)
    assert runner._schedule_master_refresh() is True
    deadline = time.monotonic() + 2
    while runner._master_refresh_inflight and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner._master_refresh_inflight is False
    assert runner._master_refresh_error is None
    runner.stop()


def test_expiry_and_per_index_spot_gates_are_published_before_any_spot_tick():
    """Expiry diagnostics must not wait for spot; NIFTY/BANKNIFTY freshness stays separate."""
    import time

    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    started = runner.start(rows)
    assert started["enabled"] is True

    initial = runner.health_snapshot()
    assert initial["option_expiry_selection"]["NIFTY"]["selected_expiry"] == "2026-11-26"
    assert initial["option_expiry_selection"]["NIFTY"]["expiry_type"] == "MONTHLY"
    assert initial["option_expiry_selection"]["BANKNIFTY"]["selected_expiry"] == "2026-12-24"
    assert initial["option_expiry_selection"]["BANKNIFTY"]["expiry_type"] == "MONTHLY"
    assert initial["spot_freshness"]["NIFTY"]["status"] == "WAITING_FOR_TICK"
    assert initial["spot_freshness"]["BANKNIFTY"]["status"] == "WAITING_FOR_TICK"
    assert initial["option_bootstrap_by_underlying"]["NIFTY"]["status"] == "WAITING_FOR_SPOT_DATA"
    assert initial["option_bootstrap_by_underlying"]["BANKNIFTY"]["status"] == "WAITING_FOR_SPOT_DATA"
    assert runner.lifecycle.snapshot()["options_active"] is False

    spot_consumer = runner.lifecycle.SPOT_CONSUMER
    manager.callbacks[spot_consumer](MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=time.time_ns(),
        ltp=22000.0, underlying="NIFTY",
    ))
    assert _wait_until(lambda: runner.health_snapshot()["spot_freshness"]["NIFTY"]["fresh"])
    partial = runner.health_snapshot()
    assert partial["spot_freshness"]["NIFTY"]["status"] == "LIVE"
    assert partial["spot_freshness"]["BANKNIFTY"]["status"] == "WAITING_FOR_TICK"
    assert partial["option_bootstrap_by_underlying"]["NIFTY"]["status"] == "READY_FOR_BOOTSTRAP"
    assert partial["option_bootstrap_by_underlying"]["BANKNIFTY"]["status"] == "WAITING_FOR_SPOT_DATA"
    # The locked 48-contract option subscription remains all-or-nothing; a
    # single index tick must never be borrowed to derive the other index's ATM.
    assert runner.lifecycle.snapshot()["options_active"] is False
    runner.stop()



def test_start_waits_for_off_drain_and_teardown_before_reopening_admission():
    from threading import Event, Thread
    import time

    observer_entered = Event()
    release_observer = Event()
    off_done = Event()
    on_done = Event()
    rows = _rows()

    def observer(_record):
        observer_entered.set()
        assert release_observer.wait(timeout=3.0)

    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows), manager=RunnerManager(), observe=observer,
    )
    assert runner.start(rows)["enabled"] is True
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"), symbol="NIFTY",
        instrument_type=InstrumentType.INDEX, timestamp_ns=time.time_ns(),
        ltp=22000.0, underlying="NIFTY",
    )
    callback = Thread(target=runner._on_record, args=(record,))
    callback.start()
    assert observer_entered.wait(timeout=1.0)

    off_result = {}
    off = Thread(target=lambda: (off_result.update(runner.stop()), off_done.set()))
    off.start()
    assert _wait_until(lambda: runner.readiness_snapshot()["enabled"] is False)
    assert runner._stopping is True

    on_result = {}
    on = Thread(target=lambda: (on_result.update(runner.start(rows)), on_done.set()))
    on.start()
    time.sleep(0.05)
    assert not on_done.is_set(), "ON must remain parked while OFF drains callbacks and tears down"

    release_observer.set()
    callback.join(timeout=2.0)
    off.join(timeout=2.0)
    on.join(timeout=3.0)
    assert not callback.is_alive()
    assert not off.is_alive()
    assert not on.is_alive()
    assert off_done.is_set() and on_done.is_set()
    assert off_result["enabled"] is False
    assert on_result["enabled"] is True
    assert runner.readiness_snapshot()["enabled"] is True
    assert runner._callbacks_inflight == 0
    runner.stop()

def test_runner_recovers_handler_failed_lane_only_after_serialized_full_lifecycle_restart(monkeypatch):
    import time

    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    assert runner.start(rows)["enabled"] is True

    original = runner.state.on_record
    attempts = {"count": 0}

    def fail_once(record):
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise OSError("injected journal commit failure")
        return original(record)

    monkeypatch.setattr(runner.state, "on_record", fail_once)
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "900777"),
        symbol="NIFTY-FUT",
        instrument_type=InstrumentType.FUTURE,
        timestamp_ns=time.time_ns(),
        ltp=22000.0,
        underlying="NIFTY",
    )
    runner._on_record(record)
    assert _wait_until(
        lambda: runner.health_snapshot()["event_transport"]["lanes"]["futures"]["status"]
        == "DEGRADED_HANDLER"
    )
    assert runner.health_snapshot()["event_transport"]["lanes"]["futures"]["handler_errors"] == 1
    assert runner.health_snapshot()["event_transport"]["lanes"]["spot"]["status"] == "RUNNING"

    # Recovery is deliberately a serialized runner OFF/ON transaction. It
    # reuses the existing lifecycle and socket manager; it never adds owners.
    stopped = runner.stop()
    assert stopped["enabled"] is False
    restarted = runner.start(rows)
    assert restarted["enabled"] is True
    assert manager.snapshot()["active_subscriptions"] == 4

    next_record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", "900777"),
        symbol="NIFTY-FUT",
        instrument_type=InstrumentType.FUTURE,
        timestamp_ns=time.time_ns() + 1,
        ltp=22001.0,
        underlying="NIFTY",
    )
    runner._on_record(next_record)
    assert _wait_until(
        lambda: runner.health_snapshot()["event_transport"]["lanes"]["futures"]["processed"] >= 1
    )
    lane = runner.health_snapshot()["event_transport"]["lanes"]["futures"]
    assert lane["status"] == "RUNNING"
    assert lane["handler_errors"] == 1
    assert attempts["count"] == 2
    runner.stop()

def test_runner_start_does_not_clear_state_while_previous_event_worker_is_in_flight(monkeypatch):
    from threading import Event
    import time

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "99001"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=time.time_ns(),
        ltp=22000.0,
        underlying="NIFTY",
    )
    assert runner.state.on_record(record) is True
    key = record.instrument.value
    assert runner.state.latest(key) is not None

    entered, release = Event(), Event()
    original_handler = runner.state.on_record

    def blocked_handler(incoming):
        entered.set()
        assert release.wait(timeout=3.0)
        return original_handler(incoming)

    monkeypatch.setattr(runner.state, "on_record", blocked_handler)
    incoming = MarketDataRecord(
        instrument=record.instrument,
        symbol=record.symbol,
        instrument_type=record.instrument_type,
        timestamp_ns=record.timestamp_ns + 1,
        ltp=22001.0,
        underlying="NIFTY",
    )
    runner._on_record(incoming)
    assert entered.wait(timeout=1.0)

    original_stop = runner._event_transport.stop
    monkeypatch.setattr(
        runner._event_transport,
        "stop",
        lambda **_kwargs: original_stop(timeout=0.01, drain=True),
    )
    try:
        runner.stop()
        assert False, "OFF must report an event worker that did not drain"
    except TimeoutError:
        pass

    assert runner.state.latest(key) is not None
    try:
        runner.start(rows)
        assert False, "ON must be rejected while the previous generation is still in flight"
    except RuntimeError as exc:
        assert "quiescent OFF state" in str(exc)
    assert runner.state.latest(key) is not None

    release.set()
    assert _wait_until(
        lambda: runner._event_transport.snapshot()["total_worker_count"] == 0
    )
    monkeypatch.setattr(runner._event_transport, "stop", original_stop)
    assert original_stop(timeout=1.0, drain=True) is True
    restarted = runner.start(rows)
    assert restarted["enabled"] is True
    assert runner.state.latest(key) is None
    runner.stop()



def test_runner_pipeline_observability_tracks_real_durable_admission_and_consumer_delivery(tmp_path):
    import time
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    rows = _rows()
    manager = RunnerManager()
    journal = SharedIndexObservationJournal(
        str(tmp_path / "runner-pipeline-observability.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    delivered = []
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows),
        manager=manager,
        admit=journal.admit_with_sequence,
    )
    runner.register_durable_consumer(
        "pipeline-observability-reader",
        delivered.append,
        journal,
        page_size=8,
    )
    try:
        assert runner.start(rows)["enabled"] is True
        future = next(
            row for row in rows
            if row.get("instrumenttype") == "FUTIDX" and row.get("name") == "NIFTY"
        )
        record = MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", str(future["token"])),
            symbol=future["symbol"],
            instrument_type=InstrumentType.FUTURE,
            timestamp_ns=time.time_ns(),
            ltp=22000.0,
            underlying="NIFTY",
        )
        runner._on_record(record)

        assert _wait_until(lambda: len(delivered) == 1)
        assert _wait_until(lambda: (
            runner.health_snapshot()["pipeline_observability"]["consumer_hub"]["processed"] == 1
        ))
        health = runner.health_snapshot()
        pipeline = health["pipeline_observability"]
        assert pipeline["status"] == "RUNNING"
        assert pipeline["transport"]["accepted"] >= 1
        assert pipeline["transport"]["processed"] >= 1
        assert pipeline["state_admission"]["durable_admitted_ticks"] == 1
        assert pipeline["state_admission"]["accepted_ticks"] == 1
        assert pipeline["consumer_hub"]["processed"] == 1
        assert pipeline["consumer_hub"]["failed_consumers"] == []
        assert journal.load_consumer_checkpoint("pipeline-observability-reader") > 0
    finally:
        runner.stop()
        journal.close(timeout=5.0)


def test_pipeline_observability_marks_failed_consumer_as_degraded_even_when_transport_is_healthy():
    result = _pipeline_observability_snapshot(
        {"accepted_ticks": 1, "durable_admitted_ticks": 1},
        {
            "enabled": True,
            "lanes": {
                "spot": {"status": "RUNNING"},
                "options": {"status": "RUNNING"},
                "futures": {"status": "RUNNING"},
            },
        },
        {
            "enabled": True,
            "consumers": {
                "iv-skew-flip-nifty_weekly": {
                    "status": "FAILED", "errors": 1,
                },
            },
        },
    )

    assert result["status"] == "DEGRADED"
    assert result["consumer_hub"]["failed_consumers"] == ["iv-skew-flip-nifty_weekly"]
    assert result["consumer_hub"]["callback_errors"] == 1


def test_runner_durable_consumer_failure_isolated_and_recovery_preserves_healthy_peer(tmp_path):
    import time
    from threading import Event
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

    rows = _rows()
    manager = RunnerManager()
    journal = SharedIndexObservationJournal(
        str(tmp_path / "runner-consumer-failure-isolation.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    attempts = []
    healthy_seen = []
    healthy_done = Event()
    recovered_done = Event()

    def flaky_consumer(record):
        attempts.append(record.instrument.token)
        if len(attempts) == 1:
            raise RuntimeError("injected IV consumer callback failure")
        recovered_done.set()

    def healthy_consumer(record):
        healthy_seen.append(record.instrument.token)
        healthy_done.set()

    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows),
        manager=manager,
        admit=journal.admit_with_sequence,
    )
    runner.register_durable_consumer("injected-failure-reader", flaky_consumer, journal)
    runner.register_durable_consumer("healthy-peer-reader", healthy_consumer, journal)
    try:
        assert runner.start(rows)["enabled"] is True
        future = next(
            row for row in rows
            if row.get("instrumenttype") == "FUTIDX" and row.get("name") == "NIFTY"
        )
        record = MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", str(future["token"])),
            symbol=future["symbol"],
            instrument_type=InstrumentType.FUTURE,
            timestamp_ns=time.time_ns(),
            ltp=22000.0,
            underlying="NIFTY",
        )
        runner._on_record(record)

        assert healthy_done.wait(4.0)
        assert _wait_until(lambda: (
            runner.consumer_snapshot()["consumers"]["injected-failure-reader"]["status"] == "FAILED"
        ))
        failed_pipeline = runner.health_snapshot()["pipeline_observability"]
        assert failed_pipeline["status"] == "DEGRADED"
        assert failed_pipeline["consumer_hub"]["failed_consumers"] == ["injected-failure-reader"]
        assert healthy_seen == [str(future["token"])]

        assert runner.recover_consumer("injected-failure-reader") is True
        assert recovered_done.wait(4.0)
        assert _wait_until(lambda: (
            runner.consumer_snapshot()["consumers"]["injected-failure-reader"]["checkpoint_sequence"] > 0
        ))
        recovered_pipeline = runner.health_snapshot()["pipeline_observability"]
        assert recovered_pipeline["status"] == "RUNNING"
        assert recovered_pipeline["consumer_hub"]["failed_consumers"] == []
        assert attempts == [str(future["token"]), str(future["token"])]
        assert healthy_seen == [str(future["token"])]
    finally:
        runner.stop()
        journal.close(timeout=5.0)



def _cpu_pressure_analytics_handler(payload):
    """Spawn-importable CPU workload used to pressure only the analytics child."""
    value = 0
    for number in range(payload["iterations"]):
        value = (value * 1664525 + number + 1013904223) & 0xFFFFFFFF
    return {"checksum": value}


def test_shared_runner_callback_and_read_only_consumer_progress_during_analytics_cpu_pressure():
    """Exercise the real runner callback/event/consumer path beside an isolated CPU worker."""
    import time
    from threading import Event
    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    rows = _rows()
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows),
        manager=manager,
    )
    delivered = []
    delivered_event = Event()
    runner.register_consumer(
        "analytics-isolation-probe",
        lambda record: (delivered.append(record), delivered_event.set()),
        capacity=128,
    )
    analytics = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_cpu_pressure_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=0,
            max_payload_bytes=1024,
            max_result_bytes=1024,
            shutdown_timeout_seconds=1,
        ),
    )
    try:
        assert runner.start(rows)["enabled"] is True
        assert analytics.start() is True
        job_id = analytics.submit({"iterations": 30_000_000})
        assert job_id is not None
        # Ensure the isolated child is actively consuming CPU during the
        # callback latency sample window, rather than merely queued.
        assert _wait_until(
            lambda: analytics.snapshot()["worker_alive"]
            and analytics.snapshot()["queue_depth"] == 0,
            timeout=2.0,
        )

        instrument = InstrumentKey("NSE", "NSE", "99001")
        latencies = []
        expected = 100
        for index in range(expected):
            record = MarketDataRecord(
                instrument=instrument,
                symbol="NIFTY",
                instrument_type=InstrumentType.INDEX,
                timestamp_ns=time.time_ns() + index,
                ltp=22000.0 + index,
                underlying="NIFTY",
            )
            started = time.perf_counter()
            runner._on_record(record)
            latencies.append(time.perf_counter() - started)

        ordered = sorted(latencies)
        percentile = lambda fraction: ordered[min(
            len(ordered) - 1, int((len(ordered) - 1) * fraction)
        )]
        p50_ms = percentile(0.50) * 1000.0
        p95_ms = percentile(0.95) * 1000.0
        p99_ms = percentile(0.99) * 1000.0
        assert p50_ms < 10.0
        assert p95_ms < 25.0
        assert p99_ms < 50.0
        assert max(latencies) < 0.05
        assert delivered_event.wait(timeout=3.0)
        assert _wait_until(lambda: len(delivered) == expected, timeout=3.0)
        assert len(delivered) == expected
        lane_totals = runner.snapshot()["event_transport"]["lanes"]
        assert sum(int(lane.get("processed", 0)) for lane in lane_totals.values()) >= expected
        assert analytics.snapshot()["worker_alive"] is True
    finally:
        analytics.stop()
        runner.stop()


def _crash_once_analytics_handler(payload):
    """Crash the isolated child on demand; normal jobs prove post-restart readiness."""
    import os

    if payload.get("crash"):
        os._exit(23)
    return {"value": payload.get("value")}


def test_shared_runner_delivery_continues_across_analytics_worker_crash_and_restart():
    """Analytics crash/restart must not pause or own the Shared Runner pipeline."""
    import time
    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    rows = _rows()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows),
        manager=RunnerManager(),
    )
    delivered = []
    runner.register_consumer(
        "analytics-crash-isolation-probe",
        delivered.append,
        capacity=64,
    )
    analytics = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_crash_once_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=4,
            result_capacity=4,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=1,
            restart_backoff_seconds=0,
            startup_timeout_seconds=3,
            shutdown_timeout_seconds=1,
            max_payload_bytes=1024,
            max_result_bytes=1024,
        ),
    )
    try:
        assert runner.start(rows)["enabled"] is True
        assert analytics.start() is True
        old_pid = analytics.snapshot()["worker_pid"]
        crashed_job = analytics.submit({"crash": True})
        assert crashed_job is not None
        assert _wait_until(
            lambda: analytics.snapshot()["worker_alive"] is False,
            timeout=3.0,
        )

        # The runner keeps accepting and delivering ticks while the unrelated
        # analytics process is dead and before its supervisor is recovered.
        instrument = InstrumentKey("NSE", "NSE", "99001")
        for index in range(10):
            runner._on_record(MarketDataRecord(
                instrument=instrument,
                symbol="NIFTY",
                instrument_type=InstrumentType.INDEX,
                timestamp_ns=time.time_ns() + index,
                ltp=22100.0 + index,
                underlying="NIFTY",
            ))
        assert _wait_until(lambda: len(delivered) == 10, timeout=3.0)
        assert runner.snapshot()["event_transport"]["lanes"]["spot"]["processed"] >= 10

        # A crashed in-flight job is explicitly unknown and is never replayed.
        assert analytics.recover_if_needed() is True
        recovered = analytics.snapshot()
        assert recovered["worker_alive"] is True
        assert recovered["worker_pid"] != old_pid
        assert recovered["restart_count"] == 1
        terminal = analytics.poll_results()
        assert any(
            item.get("job_id") == crashed_job
            and item.get("outcome") == "unknown"
            for item in terminal
        )

        completed_job = analytics.submit({"value": "after-restart"})
        assert completed_job is not None
        assert _wait_until(
            lambda: any(
                item.get("job_id") == completed_job
                for item in analytics.poll_results()
            ),
            timeout=3.0,
        )
        assert len(delivered) == 10
        assert runner.snapshot()["event_transport"]["lanes"]["spot"]["status"] == "RUNNING"
    finally:
        analytics.stop()
        runner.stop()


def _memory_pressure_analytics_handler(payload):
    """Attempt an allocation beyond the analytics child's address-space budget."""
    import time

    try:
        allocation = bytearray(payload["allocation_bytes"])
    except MemoryError:
        time.sleep(payload.get("hold_seconds", 0.2))
        return {"memory_limit_enforced": True}
    else:
        del allocation
        return {"memory_limit_enforced": False}


def test_shared_runner_delivery_continues_during_analytics_memory_limit_pressure():
    """A child allocation failure must remain analytics-local while live ticks flow."""
    import time
    from app.analytics.isolated_process_supervisor import (
        AnalyticsProcessBudget,
        IsolatedAnalyticsProcessSupervisor,
    )

    rows = _rows()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows),
        manager=RunnerManager(),
    )
    delivered = []
    runner.register_consumer(
        "analytics-memory-isolation-probe",
        delivered.append,
        capacity=64,
    )
    analytics = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_memory_pressure_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=0,
            startup_timeout_seconds=3,
            shutdown_timeout_seconds=1,
            max_payload_bytes=1024,
            max_result_bytes=1024,
        ),
    )
    try:
        assert runner.start(rows)["enabled"] is True
        assert analytics.start() is True
        job_id = analytics.submit({
            "allocation_bytes": 2 * 1024 * 1024 * 1024,
            "hold_seconds": 0.25,
        })
        assert job_id is not None

        instrument = InstrumentKey("NSE", "NSE", "99001")
        expected = 20
        callback_latencies = []
        for index in range(expected):
            record = MarketDataRecord(
                instrument=instrument,
                symbol="NIFTY",
                instrument_type=InstrumentType.INDEX,
                timestamp_ns=time.time_ns() + index,
                ltp=22200.0 + index,
                underlying="NIFTY",
            )
            started = time.perf_counter()
            runner._on_record(record)
            callback_latencies.append(time.perf_counter() - started)

        assert max(callback_latencies) < 0.05
        assert _wait_until(lambda: len(delivered) == expected, timeout=3.0)
        assert len(delivered) == expected
        assert _wait_until(
            lambda: any(item.get("job_id") == job_id for item in analytics.poll_results()),
            timeout=3.0,
        )
        assert analytics.snapshot()["worker_alive"] is True
        assert runner.snapshot()["event_transport"]["lanes"]["spot"]["processed"] >= expected
    finally:
        analytics.stop()
        runner.stop()


def test_ingress_does_not_wait_for_lifecycle_lock():
    from threading import Event, Thread
    import time

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    done = Event()
    errors = []

    def send():
        try:
            runner._on_record(MarketDataRecord(
                instrument=InstrumentKey("NSE", "NSE", "99001"),
                symbol="NIFTY", instrument_type=InstrumentType.INDEX,
                timestamp_ns=time.time_ns(), ltp=22000.0, underlying="NIFTY",
            ))
        except Exception as exc:
            errors.append(exc)
        finally:
            done.set()

    assert runner.start(rows)["enabled"] is True
    thread = Thread(target=send)
    try:
        # Lifecycle maintenance can hold this lock while broker callbacks
        # enqueue. Ingress must finish without acquiring it.
        with runner._lock:
            thread.start()
            assert done.wait(1.0)
            assert not errors
    finally:
        thread.join(timeout=2.0)
        runner.stop()


def test_failed_start_retains_state_until_all_workers_quiesce(monkeypatch):
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=RunnerManager())
    cleared = []
    monkeypatch.setattr(runner.state, "clear", lambda: cleared.append(True))
    monkeypatch.setattr(runner._event_transport, "stop", lambda **kwargs: False)
    monkeypatch.setattr(runner._instrument_recovery, "stop", lambda **kwargs: True)
    monkeypatch.setattr(runner._consumer_hub, "stop", lambda **kwargs: True)
    monkeypatch.setattr(runner.lifecycle, "stop", lambda: None)
    monkeypatch.setattr(runner._control_worker, "stop", lambda: True)
    runner._start_error = "injected startup failure"
    runner._cleanup_failed_start()
    assert not cleared
    assert "state retained fail-closed" in runner._start_error



def test_callback_ingress_does_not_wait_for_runner_rotation_lock(monkeypatch):
    from threading import Event, Thread

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    done = Event()
    admitted = []
    monkeypatch.setattr(runner._event_transport, "enqueue_result",
                        lambda record, *, owner_generation: admitted.append((record, owner_generation)) or TransportAdmission.ACCEPTED)
    record = object()
    thread = Thread(target=lambda: (runner._on_record(record), done.set()))
    try:
        # This is the lock held by ATM/futures rollover while broker I/O
        # runs. A callback must be able to enqueue and finish under it.
        with runner._lock:
            generation = runner._run_generation
            thread.start()
            assert done.wait(1.0)
            assert admitted == [(record, generation)]
        runner.stop()
        runner._on_record(record)
        assert admitted == [(record, generation)]
    finally:
        thread.join(timeout=2.0)
        runner.stop()


def test_ingress_timeout_keeps_transport_ownership_and_blocks_new_generation(monkeypatch):
    from threading import Event, Thread

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    runner._ingress_drain_timeout_seconds = 0.05
    entered, release = Event(), Event()
    admissions = []

    def blocked_enqueue(record, *, owner_generation):
        admissions.append(owner_generation)
        entered.set()
        assert release.wait(3.0)
        return TransportAdmission.ACCEPTED

    monkeypatch.setattr(runner._event_transport, "enqueue_result", blocked_enqueue)
    thread = Thread(target=runner._on_record, args=(object(),))
    thread.start()
    try:
        assert entered.wait(1.0)
        with pytest.raises(TimeoutError, match="ingress callbacks did not drain"):
            runner.stop()
        assert runner._ingress_generation is None
        assert runner._callbacks_inflight == 1
        assert runner._event_transport.snapshot()["enabled"] is True
        with pytest.raises(RuntimeError, match="quiescent OFF state"):
            runner.start(rows)
        runner._on_record(object())
        assert len(admissions) == 1
    finally:
        release.set()
        thread.join(timeout=2.0)
        runner.stop()
    assert runner._callbacks_inflight == 0
    assert runner.start(rows)["enabled"] is True
    runner.stop()


def test_spot_lane_publication_does_not_wait_for_rotation_and_never_regresses(monkeypatch):
    from threading import Event, Thread
    from types import SimpleNamespace

    rows = _rows()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager())
    assert runner.start(rows)["enabled"] is True
    generation = runner._run_generation
    now = time.time_ns()
    published = []
    control = []
    monkeypatch.setattr(runner.state, "on_record", lambda record: True)
    monkeypatch.setattr(runner.state, "take_admission_sequence", lambda record: 42)
    monkeypatch.setattr(runner._consumer_hub, "publish",
                        lambda record, *, journal_sequence: published.append((record.timestamp_ns, journal_sequence)))
    monkeypatch.setattr(runner._control_worker, "submit",
                        lambda symbol, record, epoch: control.append((symbol, record.timestamp_ns, epoch)))

    def event(ts, epoch=generation):
        record = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "99001"),
            symbol="NIFTY", instrument_type=InstrumentType.INDEX,
            timestamp_ns=ts, ltp=22000.0, underlying="NIFTY",
        )
        return SimpleNamespace(record=record, owner_generation=epoch)

    done = Event()
    results = []

    def deliver():
        try:
            for item in (event(now), event(now - 1), event(now + 1, generation - 1)):
                results.append(runner._process_market_data_event(item))
        finally:
            done.set()

    thread = Thread(target=deliver)
    try:
        with runner._lock:
            thread.start()
            assert done.wait(1.0), "spot partition must not wait for lifecycle lock"
            assert results == [True, True, True]
            assert runner._spot_records_snapshot()["NIFTY"].timestamp_ns == now
            assert control == [("NIFTY", now, generation)]
            assert published == [(now, 42), (now - 1, 42), (now + 1, 42)]
        runner.stop()
        assert runner._spot_records_snapshot() == {}
        assert runner._process_market_data_event(event(now + 2)) is True
        assert runner._spot_records_snapshot() == {}
        assert len(control) == 1
    finally:
        thread.join(timeout=2.0)
        runner.stop()


def test_ingress_distinguishes_exact_duplicate_from_real_rejection(monkeypatch):
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=RunnerManager())
    runner.start(_rows())
    try:
        for result, expected in (
            (TransportAdmission.ACCEPTED, None),
            (TransportAdmission.EXACT_DUPLICATE_REJECTED,
             NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED),
            (TransportAdmission.LANE_FENCED,
             NormalizedCallbackDisposition.LANE_FENCED_REJECTED),
        ):
            monkeypatch.setattr(runner._event_transport, "enqueue_result", lambda *args, **kwargs: result)
            assert runner._on_record(object()) is expected
            assert runner._callbacks_inflight == 0
        monkeypatch.setattr(runner._event_transport, "enqueue_result",
                            lambda *args, **kwargs: TransportAdmission.REJECTED)
        assert runner._on_record(object()) is NormalizedCallbackDisposition.ADMISSION_REJECTED
        assert runner._callbacks_inflight == 0
    finally:
        runner.stop()



def test_reported_readiness_fences_stopped_transport_without_changing_quote_policy():
    from app.market_data.shared_index_market_data_runner import _fence_reported_readiness

    def report(lane_status="RUNNING", consistent=True):
        snapshot = {
            "enabled": True,
            "event_transport": {"enabled": True, "lanes": {
                lane: {"status": lane_status} for lane in ("spot", "options", "futures")
            }},
            "readiness": {
                "live_data_ready": True, "core_market_data_ready": True,
                "readiness_reason": "READY", "core_market_data_available": True,
                "core_market_data_fresh": False,
                "option_quote_coverage": {"fresh": 0, "complete": False},
            },
        }
        return _fence_reported_readiness(snapshot, generation_current=consistent)

    healthy = report()
    assert healthy["live_data_ready"] is True
    assert healthy["readiness"]["data_freshness_status"] == "LAST_KNOWN"
    stopped = report("STOPPED")
    assert stopped["live_data_ready"] is False
    assert stopped["core_market_data_ready"] is False
    assert stopped["readiness_reason"] == "EVENT_TRANSPORT_DEGRADED"
    assert len(stopped["readiness"]["degraded_transport_lanes"]) == 3
    transitioned = report(consistent=False)
    assert transitioned["live_data_ready"] is False
    assert transitioned["readiness_reason"] == "RUNNER_TRANSITION"


def test_real_shared_callback_preserves_delayed_spot_and_explicit_admission_disposition(monkeypatch):
    from dataclasses import replace
    rows, manager = _rows(), RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    runner.start(rows)
    try:
        key = InstrumentKey("NSE", "NSE", "99001")
        now = time.time_ns()
        callback = manager.callbacks[runner.lifecycle.SPOT_CONSUMER]
        first = MarketDataRecord(instrument=key, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
                                 timestamp_ns=now, ltp=22000, underlying="NIFTY")
        delayed = replace(first, timestamp_ns=now - 60_000_000_000, ltp=21990)
        assert callback(first) is None
        assert callback(delayed) is None
        assert _wait_until(lambda: runner.state.snapshot()["delayed_ticks_processed"] >= 1)
        assert runner.state.latest(key.value).ltp == 22000
        history = runner.state.observation_history_for_tokens([key.token])
        assert {row["timestamp_ns"] for row in history} >= {first.timestamp_ns, delayed.timestamp_ns}
        assert not runner.lifecycle._spot_feed._last_timestamp_ns
        assert not runner.lifecycle._spot_feed._callback_locks

        for outcome, expected in (
            (TransportAdmission.EXACT_DUPLICATE_REJECTED, NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED),
            (TransportAdmission.LANE_FENCED, NormalizedCallbackDisposition.LANE_FENCED_REJECTED),
        ):
            monkeypatch.setattr(runner._event_transport, "enqueue_result", lambda *a, **kw: outcome)
            assert callback(first) is expected
    finally:
        runner.stop()


def test_lane_only_recovery_preserves_live_runner_subscriptions_cache_and_healthy_consumer(monkeypatch):
    rows, manager = _rows(), RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=manager)
    seen = []
    runner.register_consumer("healthy", seen.append)
    runner.start(rows)
    real_handler = runner._event_transport._handler
    failed = False

    def handler(event):
        nonlocal failed
        if event.lane == "futures" and not failed:
            failed = True
            raise RuntimeError("injected isolated handler fault")
        return real_handler(event)

    monkeypatch.setattr(runner._event_transport, "_handler", handler)
    try:
        spot_key = InstrumentKey("NSE", "NSE", "99001")
        futures_key = next(key for key in manager.registry.active_keys()
                           if manager.registry.get(key).instrument_type == "future")
        spot = MarketDataRecord(instrument=spot_key, symbol="NIFTY", instrument_type=InstrumentType.INDEX,
                                timestamp_ns=time.time_ns(), ltp=22000, underlying="NIFTY")
        descriptor = manager.registry.get(futures_key)
        future = MarketDataRecord(instrument=futures_key, symbol=descriptor.symbol, instrument_type=InstrumentType.FUTURE,
                                  timestamp_ns=time.time_ns(), ltp=22010, underlying=descriptor.underlying)
        manager.callbacks[runner.lifecycle.SPOT_CONSUMER](spot)
        assert _wait_until(lambda: any(item.instrument == spot_key for item in seen))
        manager.callbacks[runner.lifecycle.FUTURES_CONSUMER](future)
        assert _wait_until(lambda: runner._event_transport.snapshot()["lanes"]["futures"]["status"] == "DEGRADED_HANDLER")

        original_callbacks = dict(manager.callbacks)
        original_subscriptions = tuple(manager.registry.subscriptions())
        original_generation = runner._run_generation
        initial_spot_generation = runner._event_transport.snapshot()["lanes"]["spot"]["lane_generation"]
        assert runner.recover_event_transport_lanes(lanes=("futures",))["status"] == "RECOVERED"
        assert manager.callbacks == original_callbacks
        assert tuple(manager.registry.subscriptions()) == original_subscriptions
        assert runner._run_generation == original_generation
        assert runner.state.latest(spot_key.value).ltp == spot.ltp
        assert runner._event_transport.snapshot()["lanes"]["spot"]["lane_generation"] == initial_spot_generation
        manager.callbacks[runner.lifecycle.FUTURES_CONSUMER](future)
        assert _wait_until(lambda: any(item.instrument == futures_key for item in seen))
        assert runner.health_snapshot()["pipeline_observability"]["transport"]["historical_local_loss_lanes"] == ["futures"]
    finally:
        runner.stop()


def test_runner_continuation_ack_is_required_before_state_and_consumer_publication():
    from app.market_data.shared_index_admission_continuation import AdmissionTicket
    rows = _rows()
    tickets, delivered = [], []
    def submit(record):
        receipt = AdmissionTicket()
        tickets.append((record, receipt))
        return receipt
    def forbidden(_):
        raise AssertionError("blocking admission on continuation worker")

    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager(),
                                         admit=forbidden, submit_admission=submit)
    runner.register_consumer("receipt-test", delivered.append)
    runner.start(rows)
    try:
        record = MarketDataRecord(InstrumentKey("NSE", "NSE", "99001"), "NIFTY",
                                  InstrumentType.INDEX, time.time_ns(), ltp=22000., underlying="NIFTY")
        runner._on_record(record)
        assert _wait_until(lambda: len(tickets) == 1)
        assert runner.latest(record.instrument.value) is None and not delivered
        lane = runner._event_transport.snapshot()["lanes"]["spot"]
        assert lane["deferred_in_flight"] == 1
        tickets[0][1]._resolve()
        assert _wait_until(lambda: delivered == [record])
        assert runner.latest(record.instrument.value) == record
    finally:
        for _, ticket in tickets:
            if not ticket.done():
                ticket._resolve()
        runner.stop()


@pytest.mark.parametrize("synchronous", [False, True])
def test_runner_microbatch_preserves_every_distinct_coarse_timestamp_tick(synchronous):
    from dataclasses import replace
    from app.market_data.shared_index_admission_continuation import AdmissionTicket

    rows = _rows()
    groups, delivered = [], []
    def submit(records):
        ticket = AdmissionTicket()
        groups.append((records, ticket))
        return ticket

    def forbidden(_):
        raise AssertionError("microbatch unexpectedly used single admission")

    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(rows), manager=RunnerManager(),
                                         admit=forbidden, submit_admission=None if synchronous else forbidden,
                                         submit_batch_admission=None if synchronous else submit,
                                         submit_sync_batch_admission=submit if synchronous else None)
    runner.register_consumer("microbatch-test", delivered.append)
    runner.start(rows)
    try:
        record = MarketDataRecord(InstrumentKey("NSE", "NSE", "99001"), "NIFTY",
                                  InstrumentType.INDEX, time.time_ns()-60_000_000_000,
                                  ltp=22000., underlying="NIFTY")
        runner._on_record(record)
        assert _wait_until(lambda: len(groups) == 1)
        later = [replace(record, ltp=22001.), replace(record, ltp=22001.),
                 replace(record, ltp=22002.), record]
        for item in later:
            runner._on_record(item)
        assert not delivered and runner.latest(record.instrument.value) is None
        groups[0][1]._resolve()
        assert _wait_until(lambda: len(groups) == 2)
        assert groups[1][0] == (later[0], later[2], later[3])
        assert _wait_until(lambda: delivered == [record])
        groups[1][1]._resolve()
        assert _wait_until(lambda: delivered == [record, later[0], later[2], later[3]])
        assert runner.latest(record.instrument.value) == record
        assert runner.state.snapshot()["durable_admitted_ticks"] == 4
        lane = runner._event_transport.snapshot()["lanes"]["spot"]
        assert lane["microbatch_max_size"] == 4 and lane["handler_declined"] == 1
    finally:
        for _, ticket in groups:
            if not ticket.done():
                ticket._resolve()
        runner.stop()



def test_strategy_epoch_fence_is_separate_from_readiness_contract():
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=RunnerManager())
    runner._running = True
    runner._run_generation = 14
    assert runner.strategy_epoch_snapshot() == (True, 14)
    with runner.strategy_epoch_guard(14) as current:
        assert current is True
    with runner.strategy_epoch_guard(13) as current:
        assert current is False
    runner._stopping = True
    assert runner.strategy_epoch_snapshot() == (False, 14)
    with runner.strategy_epoch_guard(14) as current:
        assert current is False


def test_choose_nearest_future_rolls_at_1530_ist_on_expiry_day():
    from datetime import datetime
    from zoneinfo import ZoneInfo

    ist = ZoneInfo("Asia/Kolkata")
    rows = [
        {"exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "FUTIDX", "expiry": "26NOV2026", "token": "101", "symbol": "NIFTYNOVFUT", "lotsize": "75"},
        {"exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "FUTIDX", "expiry": "31DEC2026", "token": "102", "symbol": "NIFTYDECFUT", "lotsize": "75"},
    ]
    before_close = datetime(2026, 11, 26, 15, 29, tzinfo=ist)
    at_close = datetime(2026, 11, 26, 15, 30, tzinfo=ist)
    assert SharedIndexMarketDataRunner.choose_nearest_future(rows, "NIFTY", now=before_close)["expiry"] == "2026-11-26"
    assert SharedIndexMarketDataRunner.choose_nearest_future(rows, "NIFTY", now=at_close)["expiry"] == "2026-12-31"


def test_futures_rollover_invalidates_cache_across_1530_ist(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import app.market_data.shared_index_market_data_runner as runner_module

    ist = ZoneInfo("Asia/Kolkata")

    class FakeClockDateTime:
        current = datetime(2026, 11, 26, 15, 29, tzinfo=ist)

        @classmethod
        def now(cls, tz=None):
            return cls.current if tz is None else cls.current.astimezone(tz)

    clean_rows = [
        row for row in _rows()
        if not (row.get("instrumenttype") == "FUTIDX" and row.get("expiry") == "26NOV2026")
    ]
    clean_rows.extend([
        {"exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "FUTIDX", "expiry": "26NOV2026", "token": "101", "symbol": "NIFTYNOVFUT", "lotsize": "75"},
        {"exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "FUTIDX", "expiry": "31DEC2026", "token": "102", "symbol": "NIFTYDECFUT", "lotsize": "75"},
        {"exch_seg": "NFO", "name": "BANKNIFTY", "instrumenttype": "FUTIDX", "expiry": "26NOV2026", "token": "201", "symbol": "BANKNIFTYNOVFUT", "lotsize": "30"},
        {"exch_seg": "NFO", "name": "BANKNIFTY", "instrumenttype": "FUTIDX", "expiry": "31DEC2026", "token": "202", "symbol": "BANKNIFTYDECFUT", "lotsize": "30"},
    ])
    monkeypatch.setattr(runner_module, "datetime", FakeClockDateTime)
    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(clean_rows), manager=manager)
    try:
        runner.start(clean_rows)
        assert runner._futures_expiries == {"NIFTY": "2026-11-26", "BANKNIFTY": "2026-11-26"}
        assert runner._check_futures_rollover() == ()

        FakeClockDateTime.current = datetime(2026, 11, 26, 15, 30, tzinfo=ist)
        rolled = runner._check_futures_rollover()
        assert rolled == ("NIFTY", "BANKNIFTY")
        assert runner._futures_expiries == {"NIFTY": "2026-12-24", "BANKNIFTY": "2026-12-24"}
    finally:
        runner.stop()


def test_dashboard_spot_snapshot_clamps_small_negative_clock_skew(monkeypatch):
    import time as time_mod
    from types import SimpleNamespace

    manager = RunnerManager()
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=manager)
    fixed_now = 2_000_000_000_000_000_000
    monkeypatch.setattr(time_mod, "time_ns", lambda: fixed_now)
    runner._running = True
    monkeypatch.setattr(
        runner,
        "_spot_records_snapshot",
        lambda: {
            "NIFTY": SimpleNamespace(
                timestamp_ns=fixed_now + 500_000_000,
                as_dict=lambda: {"underlying": "NIFTY", "instrument_type": "index", "ltp": 24000.0},
            ),
            "BANKNIFTY": SimpleNamespace(
                timestamp_ns=fixed_now + 2_000_000_000,
                as_dict=lambda: {"underlying": "BANKNIFTY", "instrument_type": "index", "ltp": 52000.0},
            ),
        },
    )
    snap = runner.dashboard_spot_snapshot()
    by_sym = {row["underlying"]: row["feed_age_seconds"] for row in snap["records"]}
    assert by_sym["NIFTY"] == 0.0
    assert by_sym["BANKNIFTY"] == -2.0


def test_inactive_ingress_owner_explicitly_rejects_without_enqueue(monkeypatch):
    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=RunnerManager())
    assert runner._ingress_generation is None
    def forbidden(*args, **kwargs):
        raise AssertionError("inactive owner must not enqueue")
    monkeypatch.setattr(runner._event_transport, "enqueue_result", forbidden)
    assert runner._on_record(object()) is NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED
    assert runner._callbacks_inflight == 0



def test_first_spot_frames_during_subscribe_survive_core_roster_commit():
    """One initial frame per index is sufficient, even with no later ticks."""
    rows = _rows()

    class ImmediateSpotManager(RunnerManager):
        def subscribe(self, consumer, keys, mode=1):
            super().subscribe(consumer, keys, mode)
            if consumer.endswith(":spot"):
                for key in keys:
                    descriptor = self.registry.get(key)
                    result = self.callbacks[consumer](MarketDataRecord(
                        instrument=key, symbol=descriptor.symbol,
                        underlying=descriptor.underlying, instrument_type=InstrumentType.INDEX,
                        timestamp_ns=time.time_ns(),
                        ltp=22000.0 if descriptor.underlying == "NIFTY" else 48000.0,
                    ))
                    assert result is None

    manager = ImmediateSpotManager()
    admitted = []
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows), manager=manager,
        admit=lambda record: admitted.append(record) is None,
    )
    try:
        assert runner.start(rows)["enabled"] is True
        assert _wait_until(lambda: runner.health_snapshot()["initial_option_bootstrap_done"])
        assert set(runner._spot_records_snapshot()) == {"NIFTY", "BANKNIFTY"}
        assert len(manager.registry.subscriptions()) == 52
        assert {r.underlying for r in admitted} == {"NIFTY", "BANKNIFTY"}
    finally:
        runner.stop()


def test_startup_frame_never_admitted_if_core_subscription_rolls_back():
    rows = _rows()

    class FailingFutureManager(RunnerManager):
        def subscribe(self, consumer, keys, mode=1):
            if consumer.endswith(":futures"):
                raise RuntimeError("injected futures subscribe failure")
            super().subscribe(consumer, keys, mode)
            if consumer.endswith(":spot"):
                key = keys[0]
                descriptor = self.registry.get(key)
                assert self.callbacks[consumer](MarketDataRecord(
                    instrument=key, symbol=descriptor.symbol,
                    underlying=descriptor.underlying, instrument_type=InstrumentType.INDEX,
                    timestamp_ns=time.time_ns(), ltp=22000.0,
                )) is None

    admitted = []
    manager = FailingFutureManager()
    runner = SharedIndexMarketDataRunner(
        instrument_master=FakeMaster(rows), manager=manager,
        admit=lambda record: admitted.append(record) is None,
    )
    try:
        status = runner.start(rows)
        assert status["enabled"] is False
        assert "injected futures subscribe failure" in status["last_error"]
        assert not admitted
        assert not runner._spot_records_snapshot()
        assert not manager.registry.subscriptions()
        assert runner._on_record(object()) is NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED
    finally:
        runner.stop()


def test_nifty_current_month_end_kept_until_actual_1530_close():
    rows = [
        {"exch_seg": "NFO", "name": "NIFTY", "instrumenttype": "OPTIDX", "expiry": expiry}
        for expiry in ("22DEC2026", "29DEC2026", "05JAN2027", "26JAN2027")
    ] + [
        {"exch_seg": "NFO", "name": "BANKNIFTY", "instrumenttype": "OPTIDX", "expiry": expiry}
        for expiry in ("29DEC2026", "26JAN2027")
    ]
    tz = ZoneInfo("Asia/Kolkata")
    before = RealDateTime(2026, 12, 29, 15, 29, 59, tzinfo=tz)
    at = RealDateTime(2026, 12, 29, 15, 30, tzinfo=tz)
    before_selection = SharedIndexMarketDataRunner._build_option_expiry_selection(rows, now=before)
    after_selection = SharedIndexMarketDataRunner._build_option_expiry_selection(rows, now=at)
    assert (before_selection["NIFTY"]["selected_expiry"], before_selection["NIFTY"]["expiry_type"]) == ("2026-12-29", "MONTHLY")
    assert (after_selection["NIFTY"]["selected_expiry"], after_selection["NIFTY"]["expiry_type"]) == ("2027-01-05", "WEEKLY")
    assert before_selection["BANKNIFTY"]["selected_expiry"] == "2026-12-29"
    assert after_selection["BANKNIFTY"]["selected_expiry"] == "2027-01-26"



def test_off_releases_undecided_startup_gate_before_workers_drain():
    from threading import Event, Thread
    from app.market_data.shared_index_market_data_runner import _StartupIngressGate

    runner = SharedIndexMarketDataRunner(instrument_master=FakeMaster(_rows()), manager=RunnerManager())
    # Model the narrow interleaving where OFF wins after subscription failure
    # but before the failed-start cleanup has signalled its startup workers.
    runner._startup_ingress = _StartupIngressGate(1)
    waiting = Event()
    outcome = []

    def work():
        waiting.set()
        outcome.append(runner._startup_ingress_committed(1))

    thread = Thread(target=work, daemon=True)
    thread.start()
    assert waiting.wait(1)
    try:
        runner.stop()
        thread.join(1)
        assert outcome == [False]
    finally:
        runner._startup_ingress.decided.set()
        thread.join(1)
