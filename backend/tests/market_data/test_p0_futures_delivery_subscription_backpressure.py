"""Consolidated P0 regression tests for Futures delivery, handshake subscription, and backpressure recovery."""
from __future__ import annotations

import time
from dataclasses import replace
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from threading import Barrier
from unittest.mock import MagicMock

import pytest

from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.contracts import (
    InstrumentKey,
    InstrumentType,
    MarketDataRecord,
    NormalizedCallbackDisposition,
)
from app.market_data.registry import InstrumentDescriptor, InstrumentRegistry
from app.market_data.shared_index_durable_spool import SpoolFullError
from app.market_data.shared_index_event_transport import SharedIndexEventTransport
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
from app.market_data.shared_index_spool_recorder import (
    SharedIndexSpoolRecorder,
    SpoolBackpressureError,
    SpoolRecorderError,
)
from app.market_data.websocket import MarketDataWebSocket


def _wait_until(predicate, timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


class _FakeMaster:
    def __init__(self, rows):
        self._rows = list(rows)

    def download(self, *, force=False):
        return list(self._rows)

    def resolve_index_instrument(self, symbol, exchange="NSE"):
        return {"token": "99926000" if symbol == "NIFTY" else "99926009", "symbol": symbol}


class _FakeRunnerManager:
    def __init__(self):
        self.registry = InstrumentRegistry()
        self.callbacks = {}

    def register_normalized_callback(self, consumer, callback):
        self.callbacks[consumer] = callback

    def unregister_normalized_callback(self, consumer):
        self.callbacks.pop(consumer, None)

    def subscribe(self, consumer, keys, mode=3):
        for key in keys:
            self.registry.subscribe(consumer, key, mode)
        return ()

    def unsubscribe(self, consumer, keys=None):
        for key in list(keys or self.registry.active_keys()):
            self.registry.unsubscribe(consumer, key)

    def clear_consumer(self, consumer):
        for key in list(self.registry.active_keys()):
            self.registry.unsubscribe(consumer, key)

    def resubscribe(self, consumer, keys, mode=3):
        return ()

    def snapshot(self):
        return {"connected_sockets": 1}


# Synthetic master expiry must remain active when the same regression runs
# after market close on expiry day, or in subsequent sessions. The test is
# about ingress sequence validation, not selecting expired instruments.
_ACTIVE_FUTURE_EXPIRY = (datetime.now(ZoneInfo("Asia/Kolkata")).date() + timedelta(days=31)).isoformat()


def _rows():
    return [
        {
            "symbol": "NIFTY26DEC24FUT",
            "name": "NIFTY",
            "exch_seg": "NFO",
            "instrumenttype": "FUTIDX",
            "token": "50001",
            "expiry": _ACTIVE_FUTURE_EXPIRY,
            "lotsize": "75",
        },
        {
            "symbol": "BANKNIFTY26DEC24FUT",
            "name": "BANKNIFTY",
            "exch_seg": "NFO",
            "instrumenttype": "FUTIDX",
            "token": "50002",
            "expiry": _ACTIVE_FUTURE_EXPIRY,
            "lotsize": "15",
        },
        {
            "symbol": "NIFTY",
            "name": "NIFTY",
            "exch_seg": "NSE",
            "instrumenttype": "AMXIDX",
            "token": "99926000",
        },
        {
            "symbol": "BANKNIFTY",
            "name": "BANKNIFTY",
            "exch_seg": "NSE",
            "instrumenttype": "AMXIDX",
            "token": "99926009",
        },
    ]


def _fut_descriptor(token: str = "50001", symbol: str = "NIFTY26DEC24FUT") -> InstrumentDescriptor:
    return InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", token),
        symbol=symbol,
        instrument_type="future",
        exchange="NFO",
        segment="NFO",
        underlying="NIFTY",
        expiry=_ACTIVE_FUTURE_EXPIRY,
        lot_size=75,
    )


def _spot_descriptor(token: str = "99926000", symbol: str = "NIFTY") -> InstrumentDescriptor:
    return InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", token),
        symbol=symbol,
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        underlying="NIFTY",
    )


def test_same_sequence_changed_payload_and_missing_exchange_ts_do_not_raise_or_deliver():
    registry = InstrumentRegistry()
    fut = _fut_descriptor()
    registry.register(fut)

    class _DummySocket:
        connected = True
        connecting = False

        def connect(self, *a, **kw):
            pass

        def close(self):
            pass

    manager = CommonWebSocketManager(registry, socket_factory=_DummySocket)
    runner = SharedIndexMarketDataRunner(instrument_master=_FakeMaster(_rows()), manager=_FakeRunnerManager())
    started = runner.start(_rows())
    try:
        assert started["enabled"] is True, started.get("start_error")
        # Wire runner's _on_record as the normalized callback on CommonWebSocketManager
        manager.register_normalized_callback(runner.lifecycle.FUTURES_CONSUMER, runner._on_record)
        group = SocketGroup(3, 0)
        manager._sockets[group] = _DummySocket()
        manager._socket_generation[group] = 1
        manager._route_index = {
            group: {(2, "50001"): [(runner.lifecycle.FUTURES_CONSUMER, fut.key)]}
        }

        now_ms = int(time.time() * 1000)
        # 1. Valid initial futures tick (seq=10)
        manager._on_data(
            group,
            {
                "token": "50001",
                "exchange_type": 2,
                "sequence_number": 10,
                "exchange_timestamp": now_ms,
                "last_traded_price": 2400000,
                "open_interest": 1000,
            },
            generation=1,
        )
        # 2. Exact duplicate (seq=10, same payload) -> EXACT_DUPLICATE_REJECTED
        manager._on_data(
            group,
            {
                "token": "50001",
                "exchange_type": 2,
                "sequence_number": 10,
                "exchange_timestamp": now_ms,
                "last_traded_price": 2400000,
                "open_interest": 1000,
            },
            generation=1,
        )
        # 3. Same sequence (seq=10) with CHANGED payload -> ADMISSION_REJECTED (not RuntimeError!)
        manager._on_data(
            group,
            {
                "token": "50001",
                "exchange_type": 2,
                "sequence_number": 10,
                "exchange_timestamp": now_ms,
                "last_traded_price": 2400500,
                "open_interest": 1050,
            },
            generation=1,
        )
        # 4. Same sequence (seq=10) with MISSING exchange timestamp -> ADMISSION_REJECTED
        manager._on_data(
            group,
            {
                "token": "50001",
                "exchange_type": 2,
                "sequence_number": 10,
                "last_traded_price": 2400000,
                "open_interest": 1000,
            },
            generation=1,
        )
        # 5. Valid advancing sequence (seq=11) with MISSING exchange timestamp -> ACCEPTED
        manager._on_data(
            group,
            {
                "token": "50001",
                "exchange_type": 2,
                "sequence_number": 11,
                "last_traded_price": 2401000,
                "open_interest": 1100,
            },
            generation=1,
        )

        assert _wait_until(lambda: runner.state.latest(fut.key.value) is not None and runner.state.latest(fut.key.value).ltp == 24010.0)
        snap = manager.snapshot()
        assert snap["normalized_records_delivered"] == 2
        assert snap["normalized_exact_duplicate_rejections"] == 1
        assert snap["normalized_admission_rejections"] == 2
        metrics = snap["consumer_callback_metrics"][runner.lifecycle.FUTURES_CONSUMER]["normalized"]
        assert metrics["errors"] == 0
        assert metrics["successes"] == 2
        assert metrics["exact_duplicate_rejections"] == 1
        assert metrics["admission_rejections"] == 2
    finally:
        runner.stop()
        manager.close()


def test_out_of_order_and_delayed_futures_ticks():
    runner = SharedIndexMarketDataRunner(instrument_master=_FakeMaster(_rows()), manager=_FakeRunnerManager())
    started = runner.start(_rows())
    try:
        assert started["enabled"] is True, started.get("start_error")
        key = InstrumentKey("NFO", "NFO", "50001")
        now = time.time_ns()
        t1 = MarketDataRecord(
            instrument=key,
            symbol="NIFTY26DEC24FUT",
            instrument_type=InstrumentType.FUTURE,
            timestamp_ns=now,
            exchange_timestamp_ns=now,
            provider_session_id="p:3:0:1",
            provider_sequence_number=20,
            ltp=24000.0,
            underlying="NIFTY",
            expiry=_ACTIVE_FUTURE_EXPIRY,
            lot_size=75,
        )
        # Out-of-order sequence (seq=19 < 20) -> ADMISSION_REJECTED, no RuntimeError
        ooo = replace(t1, provider_sequence_number=19, timestamp_ns=now - 1_000_000, exchange_timestamp_ns=now - 1_000_000, ltp=23990.0)
        # Delayed timestamp (older exchange time) with advancing sequence (seq=21) -> ACCEPTED
        delayed = replace(t1, provider_sequence_number=21, timestamp_ns=now - 5_000_000_000, exchange_timestamp_ns=now - 5_000_000_000, ltp=23995.0)

        assert runner._on_record(t1) is None
        assert runner._on_record(ooo) is NormalizedCallbackDisposition.ADMISSION_REJECTED
        assert runner._on_record(delayed) is None

        assert _wait_until(lambda: runner.state.snapshot()["delayed_ticks_processed"] >= 1)
        # Latest price must remain at high-water timestamp (24000.0), while delayed tick is in history
        assert runner.state.latest(key.value).ltp == 24000.0
        history_ts = {row["timestamp_ns"] for row in runner.state.observation_history_for_tokens(["50001"])}
        assert t1.timestamp_ns in history_ts
        assert delayed.timestamp_ns in history_ts
        assert ooo.timestamp_ns not in history_ts
    finally:
        runner.stop()


def test_concurrent_connect_and_subscribe_groups_no_duplicate_or_lost_tokens():
    ws = MarketDataWebSocket(auth=None, auto_reconnect=False)
    subscribed_calls: list[tuple[str, int, list[dict]]] = []

    class _FakeSDK:
        def subscribe(self, correlation_id, mode, payload):
            # Snapshot payload deeply as sent
            subscribed_calls.append((correlation_id, mode, [dict(g, tokens=list(g["tokens"])) for g in payload]))

        def unsubscribe(self, *a, **kw):
            pass

        def close_connection(self):
            pass

    ws._set_subscriptions({1: ["99926000"]})
    sdk = _FakeSDK()
    ws.websocket = sdk
    ws.on_open = lambda _ws: None
    ws._wire_correlation_id = "corr"
    ws.mode = 3

    # Build socket callbacks via _build_socket-equivalent handle_open behavior by testing
    # MarketDataWebSocket._subscribe_initial_bounded + subscribe_groups concurrency directly.
    for iteration in range(25):
        subscribed_calls.clear()
        ws._set_subscriptions({1: ["99926000"]})
        ws._connected = False
        ws._connecting = True
        barrier = Barrier(2)

        def open_side():
            barrier.wait(timeout=1.0)
            with ws._lock:
                ws._connected = True
                ws._connecting = False
                initial_payload = ws._token_groups()
            ws._subscribe_initial_bounded(sdk, initial_payload)

        def sub_side():
            barrier.wait(timeout=1.0)
            ws.subscribe_groups({2: ["50001", "50002"]}, mode=3)

        import threading

        t1 = threading.Thread(target=open_side)
        t2 = threading.Thread(target=sub_side)
        t1.start()
        t2.start()
        t1.join(timeout=2.0)
        t2.join(timeout=2.0)

        # Verify every token was subscribed at least once and NEVER duplicated across calls
        seen_tokens: list[tuple[int, str]] = []
        for _corr, _mode, groups in subscribed_calls:
            for g in groups:
                for tok in g["tokens"]:
                    seen_tokens.append((g["exchangeType"], tok))
        assert sorted(seen_tokens) == [(1, "99926000"), (2, "50001"), (2, "50002")], (
            f"iteration {iteration} saw {seen_tokens}"
        )

    # Redundant subscribe_groups with already-subscribed tokens must send nothing
    subscribed_calls.clear()
    ws.subscribe_groups({2: ["50001"]}, mode=3)
    assert subscribed_calls == []


def test_spool_full_and_ipc_queue_saturation_do_not_fence_lane_and_recover(tmp_path):
    # 1. SpoolFullError -> SpoolBackpressureError -> durable_admission_failed stays False
    spool_path = tmp_path / "spool.bin"
    db_path = tmp_path / "journal.db"
    state_calls = []

    def _submit_batch_full(records):
        raise SpoolBackpressureError("spool append group failed: SpoolFullError: full")

    def _submit_one_full(record):
        raise SpoolBackpressureError("spool append failed: SpoolFullError: full")

    state = SharedIndexMarketDataState(
        admit=lambda r: (True, 1),
        submit_admission=_submit_one_full,
        submit_batch_admission=_submit_batch_full,
    )
    key = InstrumentKey("NFO", "NFO", "50001")
    rec = MarketDataRecord(
        instrument=key,
        symbol="NIFTY26DEC24FUT",
        instrument_type=InstrumentType.FUTURE,
        timestamp_ns=time.time_ns(),
        ltp=24000.0,
        underlying="NIFTY",
        expiry="2026-12-31",
        lot_size=75,
    )
    res = state.begin_batch((rec,))
    assert res == (False,)
    assert state.durable_admission_failed() is False
    assert state.snapshot()["durable_backpressure_errors"] == 1
    assert state.snapshot()["durable_admission_errors"] == 1

    # 2. IPC queue saturation in SharedIndexRecorderProcess raises SpoolBackpressureError
    proc = SharedIndexRecorderProcess(str(db_path), spool_path=str(spool_path), ipc_capacity=1)
    proc._ready.set()
    proc._process = MagicMock(is_alive=lambda: True)
    proc._io = MagicMock(is_alive=lambda: True)
    proc._pending_records = 1
    with pytest.raises(SpoolBackpressureError, match="IPC queue full"):
        proc.submit_batch_admission((rec,))

    # 3. End-to-end recovery after backpressure clears on SharedIndexEventTransport + State
    allow_admit = False
    admitted_records = []
    seq_counter = 0

    def _dynamic_batch(records):
        nonlocal seq_counter
        if not allow_admit:
            raise SpoolBackpressureError("spool capacity exhausted")
        from app.market_data.shared_index_admission_continuation import AdmissionTicket

        ticket = AdmissionTicket()
        seq_counter += 1
        admitted_records.extend(records)
        ticket._resolve()
        return ticket

    dyn_state = SharedIndexMarketDataState(
        admit=lambda r: (True, 1),
        submit_admission=lambda r: _dynamic_batch((r,)),
        submit_batch_admission=_dynamic_batch,
    )

    def _batch_handler(events):
        adm = dyn_state.begin_batch(tuple(e.record for e in events))
        if hasattr(adm, "ticket"):
            return adm
        if dyn_state.durable_admission_failed():
            raise RuntimeError("lane fenced")
        return adm

    from app.market_data.shared_index_event_transport import (
        PRODUCTION_CONTINUATION_LIMITS,
        PRODUCTION_MICROBATCH_LIMITS,
    )

    transport = SharedIndexEventTransport(
        lambda e: True,
        batch_handler=_batch_handler,
        keyed_dispatch=True,
        continuation_limits=PRODUCTION_CONTINUATION_LIMITS,
        microbatch_limits=PRODUCTION_MICROBATCH_LIMITS,
        capacity_per_lane=16,
        partitions_per_lane=1,
    )
    transport.start()
    try:
        r1 = replace(rec, provider_session_id="s:3:0:1", provider_sequence_number=1)
        assert transport.enqueue(r1) is True
        assert _wait_until(lambda: dyn_state.snapshot()["durable_backpressure_errors"] == 1)
        # Lane MUST still be RUNNING (not fenced)
        assert transport.snapshot()["lanes"]["futures"]["status"] == "RUNNING"
        assert dyn_state.latest(key.value) is None  # fail-closed: unjournaled tick not published

        # Backpressure clears -> next tick is durably admitted and published
        allow_admit = True
        r2 = replace(rec, provider_session_id="s:3:0:1", provider_sequence_number=2, ltp=24050.0)
        assert transport.enqueue(r2) is True
        assert _wait_until(lambda: len(admitted_records) == 1)
        assert transport.snapshot()["lanes"]["futures"]["status"] == "RUNNING"
    finally:
        transport.stop(timeout=2.0)


def test_sqlite_durability_and_duplicate_protection_for_spot_and_futures(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "market_journal"))
    journal.start()
    try:
        now = time.time_ns()
        spot = MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "99926000"),
            symbol="NIFTY",
            instrument_type=InstrumentType.INDEX,
            timestamp_ns=now,
            exchange_timestamp_ns=now,
            ltp=24000.0,
            underlying="NIFTY",
        )
        fut = MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", "50001"),
            symbol="NIFTY26DEC24FUT",
            instrument_type=InstrumentType.FUTURE,
            timestamp_ns=now,
            exchange_timestamp_ns=now,
            provider_session_id="s:3:0:1",
            provider_sequence_number=1,
            ltp=24050.0,
            oi=500000,
            volume=12000,
            underlying="NIFTY",
            expiry="2026-12-31",
            lot_size=75,
        )
        ok_spot, seq_spot = journal.admit_with_sequence(spot)
        ok_fut, seq_fut = journal.admit_with_sequence(fut)
        assert ok_spot is True and seq_spot >= 1
        assert ok_fut is True and seq_fut > seq_spot

        spot_replayed = journal.replay(instrument="NSE:NSE:99926000")
        fut_replayed = journal.replay(instrument="NFO:NFO:50001")
        assert len(spot_replayed) == 1
        assert len(fut_replayed) == 1

        # Duplicate callback identity at SQLite layer is ignored without error
        dup_rec = replace(spot_replayed[0], sequence=seq_fut + 1)
        first_res = journal._serialized_repository.write_observations_if_identity_absent_batch([
            (dup_rec, 999999, None, None, now),
        ])
        second_res = journal._serialized_repository.write_observations_if_identity_absent_batch([
            (replace(dup_rec, sequence=seq_fut + 2), 999999, None, None, now),
        ])
        assert first_res == (True,)
        assert second_res == (False,)
    finally:
        journal.close()
