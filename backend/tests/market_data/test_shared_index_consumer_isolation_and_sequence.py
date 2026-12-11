from threading import Event
from time import sleep
from types import SimpleNamespace

from app.market_data.provider_sequence_tracker import ProviderSequenceTracker
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from app.scanner.iv_skew_flip.shared_runner_feed import IVSharedRunnerOptionFeedAdapter


def _wait(predicate, timeout=2.0):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        sleep(0.005)
    return bool(predicate())



def _locked_nifty_test_contracts(expiry="2026-12-10"):
    contracts = []
    for offset in range(-6, 7):
        strike = 26000 + offset * 50
        for side in ("CE", "PE"):
            token = "101" if offset == 0 and side == "CE" else f"NIFTY-{expiry}-{strike}-{side}"
            contracts.append(SimpleNamespace(
                token=token, strike=strike, option_type=side, lot_size=65,
                expiry=expiry, exchange="NFO", symbol=f"NIFTY{strike}{side}",
            ))
    return tuple(contracts)


def _locked_nifty_test_descriptors(expiry="2026-12-10"):
    return tuple(SimpleNamespace(
        key=SimpleNamespace(token=item.token), underlying="NIFTY",
        expiry=expiry, strike=item.strike, option_type=item.option_type,
        lot_size=item.lot_size,
    ) for item in _locked_nifty_test_contracts(expiry))


def test_provider_sequence_tracker_reports_gap_duplicate_and_out_of_order_per_instrument():
    tracker = ProviderSequenceTracker()
    assert tracker.observe("NIFTY", "session-a", 10)["status"] == "BASELINE"
    gap = tracker.observe("NIFTY", "session-a", 13)
    assert gap["status"] == "GAP"
    assert gap["missing_count"] == 2
    assert tracker.observe("NIFTY", "session-a", 13)["status"] == "DUPLICATE"
    assert tracker.observe("NIFTY", "session-a", 12)["status"] == "OUT_OF_ORDER"
    resumed = tracker.observe("NIFTY", "session-a", 14)
    assert resumed["status"] == "CONTIGUOUS_AFTER_GAP_UNRECOVERED"
    assert resumed["unrecovered_gap"] is True
    assert tracker.observe("BANKNIFTY", "session-a", 2)["status"] == "BASELINE"
    snapshot = tracker.snapshot()
    assert snapshot["gaps"] == 1
    assert snapshot["missing_sequence_count"] == 2
    assert "NIFTY" in snapshot["last_gaps_by_instrument"]
    assert snapshot["latest_by_instrument"]["NIFTY"]["status"] == "CONTIGUOUS_AFTER_GAP_UNRECOVERED"
    assert snapshot["last_gaps_by_instrument"]["NIFTY"]["unrecovered"] is True
    assert snapshot["recovery_policy"] == "SEPARATE_BOUNDED_SNAPSHOT_RESUBSCRIBE_SUPERVISOR; NO_HISTORICAL_TICK_REPLAY"


def test_provider_sequence_session_reset_does_not_carry_old_session_gap_into_new_session():
    tracker = ProviderSequenceTracker()
    tracker.observe("NIFTY", "session-a", 10)
    assert tracker.observe("NIFTY", "session-a", 13)["status"] == "GAP"
    baseline = tracker.observe("NIFTY", "session-b", 1)
    assert baseline["status"] == "BASELINE"
    assert baseline["unrecovered_gap"] is False
    out_of_order = tracker.observe("NIFTY", "session-b", 0)
    assert out_of_order["status"] == "OUT_OF_ORDER"
    assert out_of_order["unrecovered_gap"] is False
    resumed = tracker.observe("NIFTY", "session-b", 2)
    assert resumed["status"] == "CONTIGUOUS"
    assert resumed["unrecovered_gap"] is False
    snapshot = tracker.snapshot()
    assert snapshot["session_resets"] == 1
    assert snapshot["last_gaps_by_instrument"]["NIFTY"]["session_id"] == "session-a"


def test_provider_sequence_tracker_does_not_invent_missing_sequence_values():
    tracker = ProviderSequenceTracker()
    missing_session = tracker.observe("NIFTY", None, None)
    assert missing_session["status"] == "GAP_UNVERIFIABLE"
    assert missing_session["reason"] == "PROVIDER_SESSION_ID_UNAVAILABLE"
    missing_sequence = tracker.observe("NIFTY", "session-a", None)
    assert missing_sequence["status"] == "GAP_UNVERIFIABLE"
    assert missing_sequence["reason"] == "PROVIDER_SEQUENCE_UNAVAILABLE"
    assert tracker.snapshot()["gaps"] == 0
    assert tracker.snapshot()["gap_unverifiable"] == 2


def test_consumer_hub_slow_consumer_does_not_block_peer_consumer():
    entered, release, fast_done = Event(), Event(), Event()
    hub = SharedIndexConsumerHub(default_capacity=4)

    def slow(_record):
        entered.set()
        release.wait(2.0)

    hub.register("slow", slow)
    hub.register("fast", lambda _record: fast_done.set())
    hub.start()
    try:
        assert hub.publish({"tick": 1}) == {"slow": True, "fast": True}
        assert entered.wait(1.0)
        assert fast_done.wait(1.0)
        state = hub.snapshot()["consumers"]
        assert state["slow"]["in_flight"] == 1
        assert state["fast"]["processed"] == 1
    finally:
        release.set()
        assert hub.stop(timeout=2.0)


def test_consumer_queue_overflow_fences_only_that_consumer():
    entered, release = Event(), Event()
    hub = SharedIndexConsumerHub(default_capacity=1)
    hub.register("blocked", lambda _record: (entered.set(), release.wait(2.0)), capacity=1)
    hub.register("healthy", lambda _record: None, capacity=8)
    hub.start()
    try:
        assert hub.publish(1)["blocked"]
        assert entered.wait(1.0)
        assert hub.publish(2)["blocked"]
        assert hub.publish(3)["blocked"] is False
        snapshot = hub.snapshot()["consumers"]
        assert snapshot["blocked"]["status"] == "FAILED"
        assert snapshot["healthy"]["status"] == "RUNNING"
    finally:
        release.set()
        assert hub.stop(timeout=2.0)


def test_consumer_exception_isolated_from_peer_and_reported():
    done = Event()
    hub = SharedIndexConsumerHub()
    hub.register("broken", lambda _record: (_ for _ in ()).throw(ValueError("consumer fault")))
    hub.register("healthy", lambda _record: done.set())
    hub.start()
    try:
        hub.publish("tick")
        assert done.wait(1.0)
        # The healthy peer may finish before the broken worker has published
        # its failure state; wait for the independent worker transition rather
        # than racing an immediate diagnostic snapshot.
        assert _wait(lambda: hub.snapshot()["consumers"]["broken"]["status"] == "FAILED")
        snapshot = hub.snapshot()["consumers"]
        assert snapshot["broken"]["status"] == "FAILED"
        assert snapshot["broken"]["errors"] == 1
        assert snapshot["healthy"]["processed"] == 1
    finally:
        assert hub.stop(timeout=2.0)

def test_consumer_hub_refuses_restart_while_previous_worker_is_still_draining():
    entered, release, second_done = Event(), Event(), Event()
    hub = SharedIndexConsumerHub(default_capacity=2)

    def callback(record):
        if record == 1:
            entered.set()
            release.wait(2.0)
        elif record == 2:
            second_done.set()

    hub.register("slow", callback)
    hub.start()
    try:
        assert hub.publish(1)["slow"]
        assert entered.wait(1.0)
        assert hub.stop(timeout=0.01, drain=True) is False
        try:
            hub.start()
        except RuntimeError as exc:
            assert "still draining" in str(exc)
        else:
            raise AssertionError("hub must not report running while an old worker is draining")
        release.set()
        assert _wait(lambda: not hub._consumers["slow"].thread.is_alive())
        hub.start()
        assert hub.publish(2)["slow"]
        assert second_done.wait(1.0)
    finally:
        release.set()
        assert hub.stop(timeout=2.0, drain=True)



def test_failed_consumer_retains_record_and_recovers_with_explicit_retry():
    attempts = []
    recovered = Event()
    hub = SharedIndexConsumerHub(default_capacity=4)

    def flaky(record):
        attempts.append(record)
        if len(attempts) == 1:
            raise RuntimeError("temporary consumer failure")
        recovered.set()

    hub.register("flaky", flaky)
    hub.start()
    try:
        assert hub.publish({"sequence": 7})["flaky"] is True
        assert _wait(lambda: (
            hub.snapshot()["consumers"]["flaky"]["status"] == "FAILED"
            and not hub.snapshot()["consumers"]["flaky"]["worker_alive"]
        ))
        failed = hub.snapshot()["consumers"]["flaky"]
        assert failed["queue_depth"] == 1
        assert failed["processed"] == 0
        assert failed["errors"] == 1
        assert hub.recover("flaky") is True
        assert recovered.wait(1.0)
        state = hub.snapshot()["consumers"]["flaky"]
        assert state["processed"] == 1
        assert state["recoveries"] == 1
        assert state["queue_depth"] == 0
        assert attempts == [{"sequence": 7}, {"sequence": 7}]
    finally:
        assert hub.stop(timeout=2.0)


def test_consumer_recover_rejects_unknown_or_non_failed_consumer():
    hub = SharedIndexConsumerHub()
    hub.register("healthy", lambda _record: None)
    try:
        assert hub.recover("healthy") is False
        try:
            hub.recover("missing")
        except KeyError as exc:
            assert "unknown consumer" in str(exc)
        else:
            raise AssertionError("unknown consumer recovery must fail explicitly")
    finally:
        assert hub.stop(timeout=1.0)


def test_consumer_failed_record_uses_reserved_retry_slot_when_queue_refills():
    entered, fail_now, recovered_second = Event(), Event(), Event()
    attempts = []
    hub = SharedIndexConsumerHub(default_capacity=1)

    def callback(record):
        attempts.append(record)
        if record == "first" and attempts.count("first") == 1:
            entered.set()
            fail_now.wait(1.0)
            raise RuntimeError("retry me")
        if record == "second":
            recovered_second.set()

    hub.register("retry-slot", callback, capacity=1)
    hub.start()
    try:
        assert hub.publish("first")["retry-slot"] is True
        assert entered.wait(1.0)
        # Fill the newly available bounded queue while the first callback is
        # still in flight; failure must retain "first" outside that queue.
        assert hub.publish("second")["retry-slot"] is True
        fail_now.set()
        assert _wait(lambda: hub.snapshot()["consumers"]["retry-slot"]["status"] == "FAILED")
        failed = hub.snapshot()["consumers"]["retry-slot"]
        assert failed["retry_pending"] is True
        assert failed["queue_depth"] == 2
        assert hub.recover("retry-slot") is True
        assert recovered_second.wait(1.0)
        assert _wait(lambda: hub.snapshot()["consumers"]["retry-slot"]["processed"] == 2)
        assert attempts == ["first", "first", "second"]
        state = hub.snapshot()["consumers"]["retry-slot"]
        assert state["retry_pending"] is False
        assert state["queue_depth"] == 0
    finally:
        fail_now.set()
        assert hub.stop(timeout=2.0)



def test_overflow_fence_preserves_queued_consumer_backlog_for_recovery():
    entered, release, second_done = Event(), Event(), Event()
    seen = []
    hub = SharedIndexConsumerHub(default_capacity=1)

    def callback(record):
        seen.append(record)
        if record == 1:
            entered.set()
            release.wait(1.0)
        elif record == 2:
            second_done.set()

    hub.register("overflow-recover", callback, capacity=1)
    hub.start()
    try:
        assert hub.publish(1)["overflow-recover"] is True
        assert entered.wait(1.0)
        assert hub.publish(2)["overflow-recover"] is True
        assert hub.publish(3)["overflow-recover"] is False
        release.set()
        assert _wait(lambda: (
            hub.snapshot()["consumers"]["overflow-recover"]["status"] == "FAILED"
            and not hub.snapshot()["consumers"]["overflow-recover"]["worker_alive"]
        ))
        failed = hub.snapshot()["consumers"]["overflow-recover"]
        assert failed["queue_depth"] == 1
        assert hub.recover("overflow-recover") is True
        assert second_done.wait(1.0)
        assert seen == [1, 2]
        assert hub.snapshot()["consumers"]["overflow-recover"]["queue_depth"] == 0
    finally:
        release.set()
        assert hub.stop(timeout=2.0)


def test_consumer_delivery_preserves_journal_sequence_across_retry():
    attempts = []
    recovered = Event()
    hub = SharedIndexConsumerHub(default_capacity=2)

    def flaky(record):
        attempts.append(record)
        if len(attempts) == 1:
            raise RuntimeError("retry cursor")
        recovered.set()

    hub.register("cursor-consumer", flaky)
    hub.start()
    try:
        assert hub.publish({"tick": 1}, journal_sequence=731)["cursor-consumer"]
        assert _wait(lambda: hub.snapshot()["consumers"]["cursor-consumer"]["status"] == "FAILED")
        failed = hub.snapshot()["consumers"]["cursor-consumer"]
        assert failed["retry_pending"] is True
        assert failed["last_journal_sequence"] is None
        assert hub.recover("cursor-consumer") is True
        assert recovered.wait(1.0)
        delivered = hub.snapshot()["consumers"]["cursor-consumer"]
        assert delivered["last_journal_sequence"] == 731
        assert delivered["processed"] == 1
        assert attempts == [{"tick": 1}, {"tick": 1}]
    finally:
        assert hub.stop(timeout=2.0)


def test_consumer_hub_does_not_fabricate_journal_sequence_for_legacy_publish():
    done = Event()
    hub = SharedIndexConsumerHub()
    hub.register("legacy", lambda _record: done.set())
    hub.start()
    try:
        assert hub.publish("legacy-event")["legacy"]
        assert done.wait(1.0)
        assert hub.snapshot()["consumers"]["legacy"]["last_journal_sequence"] is None
    finally:
        assert hub.stop(timeout=2.0)



def _journal_row(sequence, token):
    from app.backtesting.historical_catalog import HistoricalRecord
    return HistoricalRecord(
        source="shared-index-runner",
        instrument=f"NFO:{token}",
        timeframe="tick",
        timestamp_ns=sequence * 1_000_000,
        sequence=sequence,
        payload={
            "exchange": "NFO", "segment": "NFO", "token": str(token),
            "symbol": f"TEST{token}", "instrument_type": "future",
            "timestamp_ns": sequence * 1_000_000, "timeframe": "tick",
            "ltp": 100.0 + sequence,
        },
    )


class _MemoryReplayJournal:
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.checkpoints = {}
        self.replay_calls = 0
        self.reserved_watermark = max((row.sequence or 0 for row in self.rows), default=0)

    def load_consumer_checkpoint(self, name):
        return self.checkpoints.get(name, 0)

    def save_consumer_checkpoint(self, name, sequence):
        self.checkpoints[name] = max(self.checkpoints.get(name, 0), sequence)
        return self.checkpoints[name]

    def latest_reserved_sequence(self):
        return max(
            self.reserved_watermark,
            max((row.sequence or 0 for row in self.rows), default=0),
        )

    def replay_all_arrivals_page(self, *, after_sequence, limit):
        self.replay_calls += 1
        rows = [row for row in self.rows if row.sequence > after_sequence]
        page = tuple(rows[:limit])
        return {"events": page, "next_cursor": page[-1].sequence if page else None}


def test_durable_consumer_replays_global_order_and_checkpoints_only_after_callback():
    from threading import Event
    journal = _MemoryReplayJournal([_journal_row(2, "2"), _journal_row(5, "5"), _journal_row(9, "9")])
    seen = []
    done = Event()
    hub = SharedIndexConsumerHub()
    hub.register_durable("iv-skew", lambda record: (seen.append(record.instrument.token), done.set() if len(seen) == 3 else None), journal)
    hub.start()
    try:
        assert done.wait(2.0)
        assert seen == ["2", "5", "9"]
        state = hub.snapshot()["consumers"]["iv-skew"]
        assert state["durable_replay"] is True
        assert state["checkpoint_sequence"] == 9
        assert journal.load_consumer_checkpoint("iv-skew") == 9
    finally:
        assert hub.stop(timeout=2.0)


def test_durable_consumer_restart_resumes_from_persisted_checkpoint():
    from threading import Event
    journal = _MemoryReplayJournal([_journal_row(3, "3"), _journal_row(8, "8")])
    first_done = Event()
    first = SharedIndexConsumerHub()
    first.register_durable("consumer-a", lambda _record: first_done.set(), journal)
    first.start()
    try:
        assert first_done.wait(2.0)
        assert _wait(lambda: journal.load_consumer_checkpoint("consumer-a") == 8)
    finally:
        assert first.stop(timeout=2.0)

    replayed = []
    second_done = Event()
    second = SharedIndexConsumerHub()
    second.register_durable(
        "consumer-a",
        lambda record: (replayed.append(record.instrument.token), second_done.set()),
        journal,
    )
    second.start()
    try:
        # A new registration starts at the persisted cursor, not from the beginning.
        assert not second_done.wait(0.15)
        assert replayed == []
        assert second.snapshot()["consumers"]["consumer-a"]["checkpoint_sequence"] == 8
    finally:
        assert second.stop(timeout=2.0)


def test_durable_consumer_callback_failure_does_not_advance_checkpoint_and_recovers():
    from threading import Event
    journal = _MemoryReplayJournal([_journal_row(4, "4")])
    attempts = []
    recovered = Event()
    hub = SharedIndexConsumerHub()
    def callback(record):
        attempts.append(record.instrument.token)
        if len(attempts) == 1:
            raise RuntimeError("retry after durable replay")
        recovered.set()
    hub.register_durable("durable-flaky", callback, journal)
    hub.start()
    try:
        assert _wait(lambda: hub.snapshot()["consumers"]["durable-flaky"]["status"] == "FAILED")
        assert journal.load_consumer_checkpoint("durable-flaky") == 0
        assert hub.recover("durable-flaky") is True
        assert recovered.wait(2.0)
        assert _wait(lambda: journal.load_consumer_checkpoint("durable-flaky") == 4)
        assert attempts == ["4", "4"]
    finally:
        assert hub.stop(timeout=2.0)



def test_durable_consumer_filters_retired_instruments_and_checkpoints_skipped_rows():
    from threading import Event
    journal = _MemoryReplayJournal([
        _journal_row(2, "active"),
        _journal_row(4, "retired"),
        _journal_row(7, "active-2"),
    ])
    seen = []
    done = Event()
    hub = SharedIndexConsumerHub()
    hub.register_durable(
        "active-universe",
        lambda record: (seen.append(record.instrument.token), done.set() if len(seen) == 2 else None),
        journal,
        record_filter=lambda record: record.instrument.token != "retired",
    )
    hub.start()
    try:
        assert done.wait(2.0)
        assert seen == ["active", "active-2"]
        assert _wait(lambda: journal.load_consumer_checkpoint("active-universe") == 7)
        snapshot = hub.snapshot()["consumers"]["active-universe"]
        assert snapshot["filtered"] == 1
        assert snapshot["checkpoint_sequence"] == 7
    finally:
        assert hub.stop(timeout=2.0)


def test_durable_consumer_filter_error_fences_without_checkpoint_advance():
    journal = _MemoryReplayJournal([_journal_row(6, "6")])
    hub = SharedIndexConsumerHub()
    hub.register_durable(
        "filter-failure",
        lambda _record: None,
        journal,
        record_filter=lambda _record: (_ for _ in ()).throw(RuntimeError("universe unavailable")),
    )
    hub.start()
    try:
        assert _wait(lambda: hub.snapshot()["consumers"]["filter-failure"]["status"] == "FAILED")
        assert journal.load_consumer_checkpoint("filter-failure") == 0
        assert hub.snapshot()["consumers"]["filter-failure"]["filtered"] == 0
    finally:
        assert hub.stop(timeout=2.0)



def test_runner_durable_consumer_intersects_active_runner_and_consumer_universe_filters():
    from threading import Event

    journal = _MemoryReplayJournal([
        _journal_row(1, "keep"),
        _journal_row(2, "retired"),
        _journal_row(3, "other"),
    ])
    hub = SharedIndexConsumerHub()
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner.state = SimpleNamespace(
        is_instrument_allowed=lambda instrument: instrument.token != "retired"
    )
    runner._consumer_hub = hub
    seen = []
    done = Event()

    runner.register_durable_consumer(
        "iv-nifty-weekly",
        lambda record: (seen.append(record.instrument.token), done.set()),
        journal,
        record_filter=lambda record: record.instrument.token == "keep",
    )
    hub.start()
    try:
        assert done.wait(2.0)
        assert _wait(lambda: journal.load_consumer_checkpoint("iv-nifty-weekly") == 3)
        assert seen == ["keep"]
        state = hub.snapshot()["consumers"]["iv-nifty-weekly"]
        assert state["filtered"] == 2
        assert state["checkpoint_sequence"] == 3
    finally:
        assert hub.stop(timeout=2.0)



def test_iv_option_adapter_receives_durable_replay_only_for_attached_expiry():
    from threading import Event
    from types import SimpleNamespace
    from app.backtesting.historical_catalog import HistoricalRecord

    journal = _MemoryReplayJournal([
        HistoricalRecord(
            source="shared-index-runner", instrument="NFO:101", timeframe="tick",
            timestamp_ns=10_000_000, sequence=1,
            payload={
                "exchange": "NFO", "segment": "NFO", "token": "101",
                "symbol": "NIFTYTEST", "instrument_type": "option",
                "underlying": "NIFTY", "expiry": "2026-12-10",
                "strike": 26000, "option_type": "CE",
                "timestamp_ns": 10_000_000, "exchange_timestamp_ns": 10_000_000,
                "ltp": 120.0, "oi": 500, "volume": 10,
            },
        ),
        HistoricalRecord(
            source="shared-index-runner", instrument="NFO:102", timeframe="tick",
            timestamp_ns=20_000_000, sequence=2,
            payload={
                "exchange": "NFO", "segment": "NFO", "token": "102",
                "symbol": "NIFTYTEST", "instrument_type": "option",
                "underlying": "NIFTY", "expiry": "2026-12-17",
                "strike": 26000, "option_type": "CE",
                "timestamp_ns": 20_000_000, "exchange_timestamp_ns": 20_000_000,
                "ltp": 125.0, "oi": 600, "volume": 12,
            },
        ),
    ])
    hub = SharedIndexConsumerHub()
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner.state = SimpleNamespace(
        is_instrument_allowed=lambda instrument: instrument.token in {"101", "102"},
        latest_records_for_tokens=lambda *_args, **_kwargs: (),
        observation_history_for_tokens=lambda *_args, **_kwargs: (),
    )
    runner._consumer_hub = hub
    runner.readiness_snapshot = lambda: {"enabled": True, "initial_option_bootstrap_done": True}
    contracts = _locked_nifty_test_contracts()
    runner.lifecycle = SimpleNamespace(option_descriptors=_locked_nifty_test_descriptors)
    runner.strategy_universe_snapshot = lambda: {
        "enabled": True, "initial_option_bootstrap_done": True,
        "run_generation": 1, "option_descriptors": _locked_nifty_test_descriptors(),
    }
    # This fixture constructs only the consumer/roster contracts, not a
    # running lifecycle. Supply the new narrow authoritative reader as well.
    runner.strategy_option_roster_snapshot = runner.strategy_universe_snapshot
    runner.unregister_consumer = lambda name, timeout=5.0: hub.unregister(name, timeout=timeout)
    universe = SimpleNamespace(
        underlying="NIFTY", expiry="2026-12-10", contracts=contracts,
    )
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="NIFTY_WEEKLY", journal=journal,
    )
    received = Event()
    try:
        state = adapter.start(universe)
        assert state["delivery"] == "DURABLE_REPLAY_ATTACHED"
        hub.start()
        assert _wait(lambda: adapter.projection_batch() is not None)
        page = adapter.projection_batch()
        assert page is not None
        assert len(page[1]) == 1
        assert page[1][0].token == "101"
        assert journal.load_consumer_checkpoint("iv-skew-flip-nifty_weekly") == 0
        history = adapter.observation_history()
        adapter.acknowledge_projection(page[0])
        assert _wait(lambda: journal.load_consumer_checkpoint("iv-skew-flip-nifty_weekly") == 2)
        assert len(history) == 1
        assert history[0].token == "101"
        assert history[0].expiry == "2026-12-10"
        assert history[0].ltp == 120.0
    finally:
        adapter.stop()
        assert hub.stop(timeout=2.0)


def test_iv_option_adapter_durable_history_deduplicates_state_snapshot_by_token_timestamp():
    from types import SimpleNamespace
    from app.backtesting.historical_catalog import HistoricalRecord

    journal = _MemoryReplayJournal([
        HistoricalRecord(
            source="shared-index-runner", instrument="NFO:101", timeframe="tick",
            timestamp_ns=10_000_000, sequence=1,
            payload={
                "exchange": "NFO", "segment": "NFO", "token": "101",
                "symbol": "NIFTYTEST", "instrument_type": "option",
                "underlying": "NIFTY", "expiry": "2026-12-10",
                "strike": 26000, "option_type": "CE",
                "timestamp_ns": 10_000_000, "exchange_timestamp_ns": 10_000_000,
                "ltp": 120.0, "oi": 500, "volume": 10,
            },
        ),
    ])
    hub = SharedIndexConsumerHub()
    runner = object.__new__(SharedIndexMarketDataRunner)
    runner.state = SimpleNamespace(
        is_instrument_allowed=lambda _instrument: True,
        latest_records_for_tokens=lambda *_args, **_kwargs: (),
        observation_history_for_tokens=lambda *_args, **_kwargs: ({
            "token": "101", "instrument_type": "option", "underlying": "NIFTY",
            "expiry": "2026-12-10", "strike": 26000, "option_type": "CE",
            "timestamp_ns": 10_000_000, "ltp": 120.0, "oi": 500, "volume": 10,
        },),
    )
    runner._consumer_hub = hub
    runner.readiness_snapshot = lambda: {"enabled": True, "initial_option_bootstrap_done": True}
    contracts = _locked_nifty_test_contracts()
    runner.lifecycle = SimpleNamespace(option_descriptors=_locked_nifty_test_descriptors)
    runner.strategy_universe_snapshot = lambda: {
        "enabled": True, "initial_option_bootstrap_done": True,
        "run_generation": 1, "option_descriptors": _locked_nifty_test_descriptors(),
    }
    # This fixture constructs only the consumer/roster contracts, not a
    # running lifecycle. Supply the new narrow authoritative reader as well.
    runner.strategy_option_roster_snapshot = runner.strategy_universe_snapshot
    runner.unregister_consumer = lambda name, timeout=5.0: hub.unregister(name, timeout=timeout)
    universe = SimpleNamespace(
        underlying="NIFTY", expiry="2026-12-10", contracts=contracts,
    )
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="NIFTY_WEEKLY", journal=journal,
    )
    try:
        adapter.start(universe)
        hub.start()
        assert _wait(lambda: adapter.projection_batch() is not None)
        page = adapter.projection_batch()
        assert page is not None
        assert len(page[1]) == 1
        assert page[1][0].token == "101"
        assert journal.load_consumer_checkpoint("iv-skew-flip-nifty_weekly") == 0
        history = adapter.observation_history()
        adapter.acknowledge_projection(page[0])
        assert _wait(lambda: journal.load_consumer_checkpoint("iv-skew-flip-nifty_weekly") == 1)
        assert len(history) == 1
        assert history[0].timestamp_ns == 10_000_000
    finally:
        adapter.stop()
        assert hub.stop(timeout=2.0)



def test_shared_runner_exposes_consumer_recovery_and_scoped_diagnostics():
    from types import SimpleNamespace

    class Hub:
        def __init__(self):
            self.recovered = []
        def recover(self, name):
            self.recovered.append(name)
            return True
        def snapshot(self):
            return {
                "enabled": True,
                "consumer_count": 1,
                "consumers": {"iv-skew-flip-nifty_weekly": {
                    "status": "FAILED", "worker_alive": False,
                    "durable_replay": True, "checkpoint_sequence": 91,
                    "recoveries": 0,
                }},
            }

    runner = object.__new__(SharedIndexMarketDataRunner)
    runner._consumer_hub = Hub()
    assert runner.recover_consumer("iv-skew-flip-nifty_weekly") is True
    assert runner._consumer_hub.recovered == ["iv-skew-flip-nifty_weekly"]
    scoped = runner.consumer_snapshot("iv-skew-flip-nifty_weekly")
    assert scoped["consumer_count"] == 1
    assert scoped["consumers"]["iv-skew-flip-nifty_weekly"]["checkpoint_sequence"] == 91
    assert runner.consumer_snapshot("missing")["consumer_count"] == 0


def test_iv_option_adapter_exposes_durable_consumer_health_and_recovery():
    from types import SimpleNamespace

    class Runner:
        def __init__(self):
            self.recovery_calls = []
        def readiness_snapshot(self):
            return {"enabled": True, "initial_option_bootstrap_done": True}
        def consumer_snapshot(self, name):
            return {"consumers": {name: {
                "status": "FAILED", "worker_alive": False, "stopping": False,
                "durable_replay": True, "queue_depth": 1, "in_flight": 0,
                "processed": 8, "errors": 1, "recoveries": 0,
                "checkpoint_sequence": 91, "filtered": 3,
                "last_error": "RuntimeError: transient callback failure",
            }}}
        def recover_consumer(self, name):
            self.recovery_calls.append(name)
            return True

    runner = Runner()
    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=runner, stream_id="NIFTY_WEEKLY", journal=object(),
    )
    adapter._started = True
    adapter._durable_registered = True
    try:
        before = adapter._durable_consumer_diagnostics()
        assert before["status"] == "FAILED"
        assert before["checkpoint_sequence"] == 91
        assert before["last_error"].startswith("RuntimeError")
        assert adapter.snapshot()["durable_consumer"]["status"] == "FAILED"
        result = adapter.recover_durable_consumer()
        assert result["status"] == "RECOVERY_STARTED"
        assert result["recovered"] is True
        assert runner.recovery_calls == ["iv-skew-flip-nifty_weekly"]
    finally:
        adapter._started = False
        adapter._durable_registered = False



def test_iv_runtime_recovers_failed_durable_consumer_with_exponential_backoff():
    from threading import RLock
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    class Feed:
        def __init__(self):
            self.status = "FAILED"
            self.recovery_calls = 0
        def snapshot(self, now_ns=None):
            return {"durable_consumer": {
                "status": self.status,
                "last_error": "RuntimeError: replay callback failed",
            }}
        def recover_durable_consumer(self):
            self.recovery_calls += 1
            return {"recovered": True, "status": "RECOVERY_STARTED"}

    runtime = object.__new__(IVSkewFlipRuntime)
    runtime._lock = RLock()
    runtime._consumer_recovery = {}
    runtime._consumer_recovery_attempts = {}
    runtime._consumer_recovery_next_ns = {}
    feed = Feed()

    first = runtime._recover_failed_option_consumer("NIFTY_WEEKLY", feed, 1_000_000_000)
    assert first["status"] == "RECOVERY_REQUESTED"
    assert first["attempts"] == 1
    assert first["retry_delay_seconds"] == 5
    assert feed.recovery_calls == 1

    backoff = runtime._recover_failed_option_consumer("NIFTY_WEEKLY", feed, 2_000_000_000)
    assert backoff["status"] == "BACKOFF"
    assert backoff["retry_in_ms"] == 4_000
    assert feed.recovery_calls == 1

    second = runtime._recover_failed_option_consumer("NIFTY_WEEKLY", feed, 6_000_000_000)
    assert second["status"] == "RECOVERY_REQUESTED"
    assert second["attempts"] == 2
    assert second["retry_delay_seconds"] == 10
    assert feed.recovery_calls == 2

    feed.status = "RUNNING"
    healthy = runtime._recover_failed_option_consumer("NIFTY_WEEKLY", feed, 7_000_000_000)
    assert healthy["status"] == "RUNNING"
    assert healthy["attempts"] == 0
    assert "NIFTY_WEEKLY" not in runtime._consumer_recovery_attempts


def test_iv_runtime_does_not_mask_typeerror_raised_inside_snapshot():
    from threading import RLock
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    class Feed:
        def snapshot(self, now_ns=None):
            raise TypeError("snapshot implementation bug")

    runtime = object.__new__(IVSkewFlipRuntime)
    runtime._lock = RLock()
    runtime._consumer_recovery = {}
    runtime._consumer_recovery_attempts = {}
    runtime._consumer_recovery_next_ns = {}

    result = runtime._recover_failed_option_consumer(
        "NIFTY_WEEKLY", Feed(), 1_000_000_000,
    )
    assert result == {
        "status": "DIAGNOSTICS_ERROR",
        "last_error": "TypeError",
    }
    assert runtime._consumer_recovery == {}


def test_iv_runtime_supports_legacy_snapshot_without_now_ns():
    from threading import RLock
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    class Feed:
        def snapshot(self):
            return {"durable_consumer": {"status": "RUNNING"}}

    runtime = object.__new__(IVSkewFlipRuntime)
    runtime._lock = RLock()
    runtime._consumer_recovery = {}
    runtime._consumer_recovery_attempts = {}
    runtime._consumer_recovery_next_ns = {}

    result = runtime._recover_failed_option_consumer(
        "NIFTY_WEEKLY", Feed(), 1_000_000_000,
    )
    assert result == {"status": "RUNNING", "attempts": 0}


def test_iv_runtime_durable_recovery_backoff_isolated_per_stream():
    from threading import RLock
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    class Feed:
        def __init__(self):
            self.calls = 0
        def snapshot(self, now_ns=None):
            return {"durable_consumer": {
                "status": "FAILED", "last_error": "RuntimeError: replay failed",
            }}
        def recover_durable_consumer(self):
            self.calls += 1
            return {"recovered": True}

    runtime = object.__new__(IVSkewFlipRuntime)
    runtime._lock = RLock()
    runtime._consumer_recovery = {}
    runtime._consumer_recovery_attempts = {}
    runtime._consumer_recovery_next_ns = {}
    nifty, banknifty = Feed(), Feed()

    nifty_first = runtime._recover_failed_option_consumer(
        "NIFTY_WEEKLY", nifty, 1_000_000_000,
    )
    bank_first = runtime._recover_failed_option_consumer(
        "BANKNIFTY_MONTHLY", banknifty, 1_000_000_000,
    )
    assert nifty_first["attempts"] == bank_first["attempts"] == 1
    assert nifty.calls == banknifty.calls == 1

    nifty_backoff = runtime._recover_failed_option_consumer(
        "NIFTY_WEEKLY", nifty, 2_000_000_000,
    )
    bank_second = runtime._recover_failed_option_consumer(
        "BANKNIFTY_MONTHLY", banknifty, 6_000_000_000,
    )
    assert nifty_backoff["status"] == "BACKOFF"
    assert bank_second["status"] == "RECOVERY_REQUESTED"
    assert bank_second["attempts"] == 2
    assert nifty.calls == 1
    assert banknifty.calls == 2


def test_durable_consumer_recovery_catches_events_admitted_while_failed():
    from threading import Event

    journal = _MemoryReplayJournal([_journal_row(1, "one")])
    attempts = []
    recovered_all = Event()
    hub = SharedIndexConsumerHub()

    def callback(record):
        token = record.instrument.token
        attempts.append(token)
        if token == "one" and attempts.count("one") == 1:
            raise RuntimeError("temporary downstream failure")
        if token == "three":
            recovered_all.set()

    hub.register_durable("continuity-consumer", callback, journal)
    hub.start()
    try:
        assert _wait(
            lambda: hub.snapshot()["consumers"]["continuity-consumer"]["status"] == "FAILED"
            and not hub.snapshot()["consumers"]["continuity-consumer"]["worker_alive"]
        )
        # New arrivals continue to be durably admitted while this consumer is
        # fenced. They must be discovered from the journal after recovery.
        assert journal.load_consumer_checkpoint("continuity-consumer") == 0
        journal.rows.extend((_journal_row(2, "two"), _journal_row(3, "three")))

        assert hub.recover("continuity-consumer") is True
        assert recovered_all.wait(2.0)
        assert _wait(
            lambda: journal.load_consumer_checkpoint("continuity-consumer") == 3
        )
        assert attempts == ["one", "one", "two", "three"]
        state = hub.snapshot()["consumers"]["continuity-consumer"]
        assert state["status"] == "RUNNING"
        assert state["checkpoint_sequence"] == 3
    finally:
        assert hub.stop(timeout=2.0)


def test_durable_consumer_stop_restart_resumes_after_last_successful_checkpoint():
    from threading import Event

    journal = _MemoryReplayJournal([_journal_row(10, "ten")])
    first_seen = Event()
    first = SharedIndexConsumerHub()
    first.register_durable(
        "restart-continuity",
        lambda _record: first_seen.set(),
        journal,
    )
    first.start()
    try:
        assert first_seen.wait(2.0)
        assert _wait(lambda: journal.load_consumer_checkpoint("restart-continuity") == 10)
    finally:
        assert first.stop(timeout=2.0)

    journal.rows.append(_journal_row(15, "fifteen"))
    replayed = []
    resumed = Event()
    second = SharedIndexConsumerHub()
    second.register_durable(
        "restart-continuity",
        lambda record: (replayed.append(record.instrument.token), resumed.set()),
        journal,
    )
    second.start()
    try:
        assert resumed.wait(2.0)
        assert replayed == ["fifteen"]
        assert _wait(lambda: journal.load_consumer_checkpoint("restart-continuity") == 15)
    finally:
        assert second.stop(timeout=2.0)


def test_iv_option_adapter_fences_late_replay_from_previous_expiry_generation():
    from types import SimpleNamespace

    adapter = IVSharedRunnerOptionFeedAdapter(
        shared_runner=object(), stream_id="NIFTY_WEEKLY",
    )
    old_universe = SimpleNamespace(
        underlying="NIFTY", expiry="2026-12-10",
        contracts=(SimpleNamespace(
            token="101", strike=26000, option_type="CE", lot_size=65,
        ),),
    )
    new_universe = SimpleNamespace(
        underlying="NIFTY", expiry="2026-12-17",
        contracts=(SimpleNamespace(
            token="102", strike=26000, option_type="CE", lot_size=65,
        ),),
    )
    adapter._attachment_generation = 2
    adapter._started = True
    adapter._universe = new_universe

    late_old_record = SimpleNamespace(
        instrument=SimpleNamespace(token="101"),
        instrument_type="option",
        option_type="CE",
        underlying="NIFTY",
        expiry="2026-12-10",
        strike=26000,
        timestamp_ns=100_000_000,
        exchange_timestamp_ns=100_000_000,
        ltp=120.0,
        bid=119.0,
        ask=121.0,
        bid_qty=10,
        ask_qty=10,
        oi=500,
        volume=20,
        payload={},
    )
    adapter._on_durable_record(late_old_record, old_universe, generation=1)

    assert adapter.observation_history() == ()
    assert len(adapter._event_history) == 0


def test_durable_recovery_keeps_consumer_failed_when_checkpoint_reload_fails():
    import pytest

    class FlakyCheckpointJournal(_MemoryReplayJournal):
        def __init__(self, rows):
            super().__init__(rows)
            self.fail_load = False
        def load_consumer_checkpoint(self, name):
            if self.fail_load:
                raise OSError("checkpoint database temporarily unavailable")
            return super().load_consumer_checkpoint(name)

    journal = FlakyCheckpointJournal([_journal_row(7, "seven")])
    callback_attempts = []
    replayed = Event()
    hub = SharedIndexConsumerHub()

    def callback(record):
        callback_attempts.append(record.instrument.token)
        if len(callback_attempts) == 1:
            raise RuntimeError("transient callback failure")
        replayed.set()

    hub.register_durable("checkpoint-retry", callback, journal)
    hub.start()
    try:
        assert _wait(
            lambda: hub.snapshot()["consumers"]["checkpoint-retry"]["status"] == "FAILED"
            and not hub.snapshot()["consumers"]["checkpoint-retry"]["worker_alive"]
        )
        journal.fail_load = True
        with pytest.raises(RuntimeError, match="checkpoint reload failed"):
            hub.recover("checkpoint-retry")

        failed = hub.snapshot()["consumers"]["checkpoint-retry"]
        assert failed["status"] == "FAILED"
        assert failed["worker_alive"] is False
        assert "checkpoint reload failed" in failed["last_error"]

        journal.fail_load = False
        assert hub.recover("checkpoint-retry") is True
        assert replayed.wait(2.0)
        assert _wait(
            lambda: journal.load_consumer_checkpoint("checkpoint-retry") == 7
        )
        assert callback_attempts == ["seven", "seven"]
    finally:
        assert hub.stop(timeout=2.0)

def test_parallel_durable_consumers_replay_independently_without_cross_stream_blocking():
    from threading import Event

    journal = _MemoryReplayJournal([
        _journal_row(1, "nifty-1"),
        _journal_row(2, "banknifty-1"),
        _journal_row(3, "nifty-2"),
        _journal_row(4, "banknifty-2"),
    ])
    slow_entered, release_slow, fast_done = Event(), Event(), Event()
    slow_seen, fast_seen = [], []
    hub = SharedIndexConsumerHub()

    def slow_callback(record):
        slow_seen.append(record.instrument.token)
        if len(slow_seen) == 1:
            slow_entered.set()
            release_slow.wait(2.0)

    def fast_callback(record):
        fast_seen.append(record.instrument.token)
        if len(fast_seen) == 4:
            fast_done.set()

    # Separate durable cursors model the NIFTY and BANKNIFTY scanner lanes.
    hub.register_durable("nifty-weekly", slow_callback, journal, page_size=2)
    hub.register_durable("banknifty-monthly", fast_callback, journal, page_size=2)
    hub.start()
    try:
        assert slow_entered.wait(1.0)
        # The slow NIFTY callback must not hold up the independent BANKNIFTY
        # worker, even though both lanes replay the same global journal.
        assert fast_done.wait(1.0)
        assert _wait(lambda: hub.snapshot()["consumers"]["banknifty-monthly"]["replay_rows"] == 4)
        assert fast_seen == ["nifty-1", "banknifty-1", "nifty-2", "banknifty-2"]
        assert journal.load_consumer_checkpoint("banknifty-monthly") == 4
        assert journal.load_consumer_checkpoint("nifty-weekly") == 0
        fast_metrics = hub.snapshot()["consumers"]["banknifty-monthly"]
        assert fast_metrics["replay_rows"] == 4
        assert fast_metrics["replay_pages"] >= 2
        assert fast_metrics["last_replay_page_size"] <= 2
        assert fast_metrics["last_replay_duration_ns"] >= 0
        assert fast_metrics["max_record_commit_duration_ns"] >= 0
        assert hub.snapshot()["consumers"]["nifty-weekly"]["in_flight"] == 1

        # Release the slow lane only after proving the fast lane completed
        # independently. Wait for its durable checkpoint before shutdown:
        # stop intentionally finishes the in-flight row only and leaves the
        # remaining journal suffix for restart/replay.
        release_slow.set()
        assert _wait(lambda: journal.load_consumer_checkpoint("nifty-weekly") == 4)
    finally:
        release_slow.set()
        assert hub.stop(timeout=2.0)

    assert slow_seen == fast_seen
    assert journal.load_consumer_checkpoint("nifty-weekly") == 4


def test_durable_replay_respects_page_boundaries_and_late_arrivals():
    from threading import Event

    journal = _MemoryReplayJournal([
        _journal_row(1, "one"),
        _journal_row(2, "two"),
        _journal_row(3, "three"),
    ])
    seen = []
    page_two_started = Event()
    release_page_two = Event()
    hub = SharedIndexConsumerHub()

    def callback(record):
        seen.append(record.instrument.token)
        if record.instrument.token == "two":
            page_two_started.set()
            release_page_two.wait(2.0)

    hub.register_durable("paged-replay", callback, journal, page_size=2)
    hub.start()
    try:
        assert page_two_started.wait(1.0)
        # A new journal arrival while the second record is in flight must be
        # found after the current page without skipping or duplicating rows.
        journal.rows.append(_journal_row(4, "four"))
        release_page_two.set()
        assert _wait(lambda: journal.load_consumer_checkpoint("paged-replay") == 4)
        assert _wait(lambda: hub.snapshot()["consumers"]["paged-replay"]["replay_rows"] == 4)
        assert seen == ["one", "two", "three", "four"]
        state = hub.snapshot()["consumers"]["paged-replay"]
        assert state["processed"] == 4
        assert state["checkpoint_sequence"] == 4
        assert state["replay_rows"] == 4
        assert state["replay_pages"] >= 2
        assert state["last_replay_page_size"] <= 2
        assert state["total_replay_duration_ns"] >= state["last_replay_duration_ns"]
    finally:
        release_page_two.set()
        assert hub.stop(timeout=2.0)

def test_durable_replay_load_benchmark_10k_records_preserves_all_checkpoints():
    from threading import Event
    from time import monotonic

    total = 10_000
    journal = _MemoryReplayJournal(
        _journal_row(sequence, f"load-{sequence}")
        for sequence in range(1, total + 1)
    )
    completed = Event()
    hub = SharedIndexConsumerHub()
    hub.register_durable(
        "load-benchmark-10k",
        lambda record: completed.set() if record.instrument.token == f"load-{total}" else None,
        journal,
        page_size=256,
    )
    started = monotonic()
    hub.start()
    try:
        assert completed.wait(15.0)
        assert _wait(
            lambda: journal.load_consumer_checkpoint("load-benchmark-10k") == total,
            timeout=5.0,
        )
        elapsed_seconds = monotonic() - started
        metrics = hub.snapshot()["consumers"]["load-benchmark-10k"]
        assert metrics["replay_rows"] == total
        assert metrics["processed"] == total
        assert metrics["checkpoint_sequence"] == total
        assert metrics["replay_pages"] >= (total // 256)
        assert metrics["replay_elapsed_ns"] > 0
        assert metrics["replay_records_per_second"] > 0
        assert elapsed_seconds > 0
        # Throughput is deliberately observed, not gated by a machine-specific
        # latency threshold. CI and runtime benchmarks can compare this metric
        # across controlled environments without flaky wall-clock assertions.
        throughput_records_per_second = total / elapsed_seconds
        assert throughput_records_per_second > 0
    finally:
        assert hub.stop(timeout=5.0)


def test_durable_shutdown_waits_for_inflight_record_and_restart_resumes_suffix():
    from threading import Event

    journal = _MemoryReplayJournal([
        _journal_row(1, "first"),
        _journal_row(2, "second"),
        _journal_row(3, "third"),
    ])
    entered, release = Event(), Event()
    first_seen = []
    first = SharedIndexConsumerHub()

    def blocking_callback(record):
        first_seen.append(record.instrument.token)
        if record.instrument.token == "first":
            entered.set()
            release.wait(2.0)

    first.register_durable("shutdown-continuity", blocking_callback, journal, page_size=1)
    first.start()
    assert entered.wait(1.0)
    try:
        # The worker must finish the in-flight callback and checkpoint before
        # stop returns; it must not begin another journal row after stopping.
        stopped = Event()
        stop_result = []

        def stop_hub():
            stop_result.append(first.stop(timeout=2.0, drain=True))
            stopped.set()

        from threading import Thread
        stopper = Thread(target=stop_hub)
        stopper.start()
        assert _wait(lambda: first.snapshot()["consumers"]["shutdown-continuity"]["stopping"])
        release.set()
        assert stopped.wait(2.0)
        stopper.join(timeout=1.0)
        assert stop_result == [True]
        assert journal.load_consumer_checkpoint("shutdown-continuity") == 1
        assert first_seen == ["first"]
    finally:
        release.set()
        if first.snapshot()["enabled"]:
            first.stop(timeout=2.0)

    resumed = []
    resumed_done = Event()
    second = SharedIndexConsumerHub()

    def resume_callback(record):
        resumed.append(record.instrument.token)
        if record.instrument.token == "third":
            resumed_done.set()

    second.register_durable("shutdown-continuity", resume_callback, journal, page_size=2)
    second.start()
    try:
        assert resumed_done.wait(2.0)
        assert _wait(lambda: journal.load_consumer_checkpoint("shutdown-continuity") == 3)
        assert resumed == ["second", "third"]
    finally:
        assert second.stop(timeout=2.0)



def test_durable_replay_rate_limits_empty_scans_and_detects_new_reservation():
    from threading import Event

    # A reservation can survive a crash without a corresponding event row.
    # The first scan observes that gap; subsequent idle polls must not repeat
    # the expensive per-instrument/per-shard query within the rescan interval.
    journal = _MemoryReplayJournal()
    journal.reserved_watermark = 5
    delivered = Event()
    hub = SharedIndexConsumerHub()
    hub.register_durable(
        "empty-replay-watermark",
        lambda _record: delivered.set(),
        journal,
    )
    hub.start()
    try:
        assert _wait(lambda: journal.replay_calls == 1)
        sleep(0.35)
        assert journal.replay_calls == 1

        journal.rows.append(_journal_row(7, "after-gap"))
        journal.reserved_watermark = 7
        assert delivered.wait(2.0)
        assert _wait(lambda: journal.load_consumer_checkpoint("empty-replay-watermark") == 7)
        assert journal.replay_calls >= 2
        state = hub.snapshot()["consumers"]["empty-replay-watermark"]
        assert state["checkpoint_sequence"] == 7
        assert state["last_empty_replay_watermark"] == 5
    finally:
        assert hub.stop(timeout=2.0)


def test_durable_replay_rechecks_same_reservation_after_late_sqlite_commit():
    journal = _MemoryReplayJournal()
    journal.reserved_watermark = 5
    delivered = Event()
    hub = SharedIndexConsumerHub()
    hub.register_durable("late-commit", lambda record: delivered.set(), journal)
    hub.start()
    try:
        assert _wait(lambda: journal.replay_calls == 1)
        journal.rows.append(_journal_row(5, "late"))
        # No new reservation and no producer wakeup: do not strand this row.
        assert delivered.wait(3)
        assert _wait(lambda: journal.load_consumer_checkpoint("late-commit") == 5)
    finally:
        assert hub.stop(timeout=2)


def test_projection_checkpoint_waits_until_durable_batch_and_replays_cancelled_page():
    journal = _MemoryReplayJournal([_journal_row(1, "a"), _journal_row(2, "b")])
    entered, release = Event(), Event()
    seen = []

    def project(records, cancelled):
        seen.append(tuple(record.instrument.token for record in records))
        entered.set()
        while not release.wait(0.01):
            if cancelled():
                raise RuntimeError("cancelled")

    hub = SharedIndexConsumerHub()
    hub.register_durable("projection", lambda record: None, journal,
                         page_size=2, projection_callback=project)
    hub.start()
    try:
        assert entered.wait(2)
        assert journal.load_consumer_checkpoint("projection") == 0
        assert hub.stop(timeout=2)
        assert journal.load_consumer_checkpoint("projection") == 0
        entered.clear()
        hub.start()
        assert entered.wait(2)
        release.set()
        assert _wait(lambda: journal.load_consumer_checkpoint("projection") == 2)
        assert seen == [("a", "b"), ("a", "b")]
        assert hub.snapshot()["consumers"]["projection"]["checkpoint_mode"] == "DURABLE_PROJECTION"
    finally:
        release.set()
        assert hub.stop(timeout=2)



def test_blocked_checkpoint_registration_does_not_block_peer_publication():
    from threading import Thread
    import pytest

    entered, release, peer_done, register_done = Event(), Event(), Event(), Event()
    hub = SharedIndexConsumerHub()
    hub.register("peer", lambda record: peer_done.set())
    hub.start()
    failures = []

    class Journal:
        def load_consumer_checkpoint(self, name):
            entered.set()
            assert release.wait(3.0)
            return 17

    def attach():
        try:
            hub.register_durable("bank", lambda record: None, Journal())
        except Exception as exc:
            failures.append(exc)
        finally:
            register_done.set()

    worker = Thread(target=attach)
    worker.start()
    try:
        assert entered.wait(1.0)
        assert hub.snapshot()["checkpoint_operations_pending"] == ["bank"]
        assert hub.publish("tick") == {"peer": True}
        assert peer_done.wait(1.0)
        with pytest.raises(ValueError, match="reserved"):
            hub.register("bank", lambda record: None)
        assert hub.unregister("bank") is False
        assert not register_done.is_set()
    finally:
        release.set()
        worker.join(2.0)
        hub.stop()
    assert not worker.is_alive()
    assert len(failures) == 1
    assert "registration invalidated" in str(failures[0])
    assert "bank" not in hub.snapshot()["consumers"]
    assert hub.snapshot()["checkpoint_operations_pending"] == []


def test_blocked_checkpoint_recovery_cannot_resurrect_after_stop():
    from threading import Thread

    entered, release, peer_done = Event(), Event(), Event()
    hub = SharedIndexConsumerHub()
    hub.register("peer", lambda record: peer_done.set())

    class Journal:
        calls = 0

        def load_consumer_checkpoint(self, name):
            self.calls += 1
            if self.calls > 1:
                entered.set()
                assert release.wait(3.0)
            return 17

    journal = Journal()
    hub.register_durable("bank", lambda record: None, journal)
    with hub._lock:
        hub._consumers["bank"].failed = True
    hub.start()
    results = []
    worker = Thread(target=lambda: results.append(hub.recover("bank")))
    worker.start()
    try:
        assert entered.wait(1.0)
        assert hub.recover("bank") is False
        assert hub.publish("tick") == {"peer": True, "bank": False}
        assert peer_done.wait(1.0)
        assert hub.stop(timeout=1.0)
        hub.start()
    finally:
        release.set()
        worker.join(2.0)
        hub.stop()
    assert not worker.is_alive()
    assert results == [False]
    assert hub.snapshot()["consumers"]["bank"]["status"] == "FAILED"
    assert hub.snapshot()["checkpoint_operations_pending"] == []


def test_sequenced_projection_preserves_equal_time_identity_and_filtered_prefix():
    from dataclasses import replace
    from app.market_data.shared_admission_roster import AdmissionRosterStamp, FIELD
    original = _journal_row(1,"a")
    stamp = AdmissionRosterStamp.for_keys("b"*32,1,("NFO:NFO:a",))
    payload = {**original.payload, "payload": {FIELD: {
        "epoch":stamp.epoch,"revision":stamp.revision,"keys_sha256":stamp.keys_sha256,
        "key_count":stamp.key_count,
    }}}
    first = replace(original,payload=payload)
    second = replace(first,sequence=2,payload={**payload,"ltp":102.})
    class Journal(_MemoryReplayJournal):
        def try_external_replay_manifest(self):
            return {"stream_id":"a"*32,"committed_sequence":3}
    journal = Journal([first,second,_journal_row(3,"b")])
    seen = []
    hub = SharedIndexConsumerHub()
    hub.register_durable("sequenced",lambda _:None,journal,page_size=3,
        projection_callback=lambda prefix,cancelled:seen.append(prefix),
        record_filter=lambda record:record.instrument.token=="a",
        sequenced_projection=True)
    hub.start()
    try:
        assert _wait(lambda:journal.load_consumer_checkpoint("sequenced")==3)
        assert len(seen)==1
        prefix=seen[0]
        assert prefix.stream_id=="a"*32 and prefix.after_sequence==0 and prefix.next_sequence==3
        assert [o.sequence for o in prefix.observations]==[1,2]
        assert [o.record.ltp for o in prefix.observations]==[101.,102.]
        assert prefix.observations[0].record.timestamp_ns==prefix.observations[1].record.timestamp_ns
        assert all(o.preflight_roster==stamp and not o.record.payload for o in prefix.observations)
        assert hub.snapshot()["consumers"]["sequenced"]["checkpoint_mode"]=="DURABLE_SEQUENCE_PROJECTION"
    finally:
        assert hub.stop(timeout=2)


def test_sequenced_projection_empty_prefix_and_manifest_failure_do_not_skip():
    class Journal(_MemoryReplayJournal):
        manifest = None
        def try_external_replay_manifest(self):
            return self.manifest
    journal=Journal([_journal_row(1,"a")])
    seen=[]
    hub=SharedIndexConsumerHub()
    hub.register_durable("sequenced",lambda _:None,journal,
        projection_callback=lambda prefix,cancelled:seen.append(prefix),
        record_filter=lambda _:False,sequenced_projection=True)
    hub.start()
    try:
        assert _wait(lambda:hub.snapshot()["consumers"]["sequenced"]["status"]=="FAILED")
        assert not seen and journal.load_consumer_checkpoint("sequenced")==0
        journal.manifest={"stream_id":"a"*32,"committed_sequence":1}
        assert hub.recover("sequenced")
        assert _wait(lambda:journal.load_consumer_checkpoint("sequenced")==1)
        assert len(seen)==1 and seen[0].observations==()
        assert seen[0].next_sequence==1
    finally:
        assert hub.stop(timeout=2)


def test_provider_tracker_capture_is_stable_and_public_snapshot_is_detached():
    tracker = ProviderSequenceTracker()
    tracker.observe("NIFTY","session",1)
    tracker.observe("NIFTY","session",4)
    capture = tracker._capture_snapshot()
    tracker.observe("NIFTY","session",5)
    tracker.observe("NIFTY","session",8)
    before = tracker._detach_snapshot(capture)
    assert before["latest_by_instrument"]["NIFTY"]["current"] == 4
    assert before["last_gaps_by_instrument"]["NIFTY"]["current"] == 4
    before["latest_by_instrument"]["NIFTY"]["current"] = 999
    before["last_gaps_by_instrument"]["NIFTY"]["current"] = 999
    assert tracker.snapshot()["latest_by_instrument"]["NIFTY"]["current"] == 8
    assert tracker._detach_snapshot(capture)["last_gaps_by_instrument"]["NIFTY"]["current"] == 4
