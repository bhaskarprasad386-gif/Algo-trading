"""Regression tests for Futures sequence session-reset reconciliation and control callbacks."""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from app.market_data.contracts import (
    InstrumentKey,
    InstrumentType,
    MarketDataRecord,
)
from app.market_data.provider_sequence_tracker import ProviderSequenceTracker
from app.market_data.shared_index_event_transport import (
    SharedIndexEventTransport,
    TransportAdmission,
)
from app.market_data.websocket import MarketDataWebSocket

IST = ZoneInfo("Asia/Kolkata")
NS = 1_000_000_000


def _ist_ns(y: int, m: int, d: int, hh: int, mm: int) -> int:
    return int(datetime(y, m, d, hh, mm, tzinfo=IST).timestamp()) * NS


def _fut_record(seq_ts: int, exchange_ts: int | None, ltp: float, *, session_id: str | None = None, seq: int | None = None) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey(exchange="NFO", segment="NFO", token="FUT_NIFTY_1"),
        symbol="NIFTY24DECFUT",
        instrument_type=InstrumentType.FUTURE,
        timestamp_ns=seq_ts,
        exchange_timestamp_ns=exchange_ts,
        provider_session_id=session_id,
        provider_sequence_number=seq,
        ltp=ltp,
        received_at_monotonic_ns=1_000_000,
    )


def test_same_day_duplicate_and_out_of_order_and_ist_session_reset():
    tracker = ProviderSequenceTracker()
    day1_open = _ist_ns(2026, 12, 24, 9, 15)
    day1_close = _ist_ns(2026, 12, 24, 15, 29)
    day2_open = _ist_ns(2026, 12, 25, 9, 15)

    # 1. Baseline & contiguous on Day 1
    assert tracker.observe("FUT1", "s1", 100, exchange_timestamp_ns=day1_open)["status"] == "BASELINE"
    assert tracker.observe("FUT1", "s1", 101, exchange_timestamp_ns=day1_close)["status"] == "CONTIGUOUS"

    # 2. Same-day duplicate & out-of-order
    assert tracker.observe("FUT1", "s1", 101, exchange_timestamp_ns=day1_close)["status"] == "DUPLICATE"
    assert tracker.observe("FUT1", "s1", 99, exchange_timestamp_ns=day1_close)["status"] == "OUT_OF_ORDER"

    # 3. Legitimate next-session reset in IST (is_nonadvancing_sequence must be False!)
    assert tracker.is_nonadvancing_sequence("FUT1", "s1", 1, exchange_timestamp_ns=day2_open) is False
    reset = tracker.observe("FUT1", "s1", 1, exchange_timestamp_ns=day2_open)
    assert reset["status"] == "BASELINE"
    assert reset["reset_reason"] == "EXCHANGE_SESSION_ROLLOVER"
    assert reset["previous_session_day"] == "2026-12-24"
    assert reset["session_day"] == "2026-12-25"

    # 4. Late previous-session packet must NOT reset or advance Day 2 baseline
    assert tracker.is_nonadvancing_sequence("FUT1", "s1", 500, exchange_timestamp_ns=day1_close) is True
    late = tracker.observe("FUT1", "s1", 500, exchange_timestamp_ns=day1_close)
    assert late["status"] == "OUT_OF_ORDER"
    assert late["reason"] == "LATE_PREVIOUS_SESSION_PACKET"
    assert tracker.observe("FUT1", "s1", 2, exchange_timestamp_ns=day2_open)["status"] == "CONTIGUOUS"


def test_reconnect_generation_change_resets_cursor():
    tracker = ProviderSequenceTracker()
    day1 = _ist_ns(2026, 12, 24, 10, 0)
    assert tracker.observe("FUT1", "proc:3:1:1", 50, exchange_timestamp_ns=day1)["status"] == "BASELINE"
    gen2 = tracker.observe("FUT1", "proc:3:1:2", 1, exchange_timestamp_ns=day1)
    assert gen2["status"] == "BASELINE"
    assert tracker.snapshot()["session_resets"] == 1


def test_futures_delivery_continuity_and_untrusted_local_timestamp_guard():
    delivered: list[float] = []
    transport = SharedIndexEventTransport(
        handler=lambda evt: delivered.append(evt.record.ltp),
        capacity_per_lane=16,
    )
    transport.start()
    try:
        day1 = _ist_ns(2026, 12, 24, 15, 29)
        day2 = _ist_ns(2026, 12, 25, 9, 15)

        # Day 1 seq=10 accepted
        r1 = transport.enqueue_result(_fut_record(day1, day1, 24000.0, session_id="p:3:2:1", seq=10))
        assert r1 == TransportAdmission.ACCEPTED

        # Unverified local timestamp (exchange_timestamp_ns=None) with lower seq=1 must NOT reset session!
        r_untrusted = transport.enqueue_result(_fut_record(day2, None, 24005.0, session_id="p:3:2:1", seq=1))
        assert r_untrusted == TransportAdmission.REJECTED

        # Verified Day 2 exchange_timestamp_ns with lower seq=1 DOES reset & deliver
        r2 = transport.enqueue_result(_fut_record(day2, day2, 24010.0, session_id="p:3:2:1", seq=1))
        assert r2 == TransportAdmission.ACCEPTED

        # Late Day 1 packet after Day 2 rollover is rejected
        r_late = transport.enqueue_result(_fut_record(day1, day1, 23990.0, session_id="p:3:2:1", seq=20))
        assert r_late == TransportAdmission.REJECTED
    finally:
        transport.stop()
    assert delivered == [24000.0, 24010.0]


def test_websocket_connect_accepts_and_preserves_on_control_message(monkeypatch):
    from types import SimpleNamespace
    import pytest
    from app.core.exceptions import TradingAppException

    ws = MarketDataWebSocket(auth=SimpleNamespace(), auto_reconnect=False)
    monkeypatch.setattr(ws, "_build_socket", lambda: (_ for _ in ()).throw(RuntimeError("stop_after_assign")))

    received: list[dict] = []
    cb = lambda msg: received.append(msg)
    with pytest.raises(TradingAppException):
        ws.connect(exchange_type=2, tokens=["FUT1"], reconnect_attempts=0, on_control_message=cb)
    assert ws.on_control_message is cb

    # Omitting on_control_message on reconnect preserves existing callback
    with pytest.raises(TradingAppException):
        ws.connect(exchange_type=2, tokens=["FUT1"], reconnect_attempts=0)
    assert ws.on_control_message is cb


def test_next_exchange_day_equal_and_higher_sequences_are_new_baselines():
    day1 = _ist_ns(2026, 12, 24, 15, 29)
    day2 = _ist_ns(2026, 12, 28, 9, 15)
    for first_sequence in (1, 100, 900):
        tracker = ProviderSequenceTracker()
        tracker.observe("FUT1", "s1", 98, exchange_timestamp_ns=day1)
        assert tracker.observe("FUT1", "s1", 100, exchange_timestamp_ns=day1)["status"] == "GAP"
        assert not tracker.is_nonadvancing_sequence(
            "FUT1", "s1", first_sequence, exchange_timestamp_ns=day2
        )
        baseline = tracker.observe("FUT1", "s1", first_sequence, exchange_timestamp_ns=day2)
        assert baseline["status"] == "BASELINE"
        assert baseline["reset_reason"] == "EXCHANGE_SESSION_ROLLOVER"
        assert baseline["unrecovered_gap"] is False
        assert tracker.snapshot()["gaps"] == 1  # retain old gap evidence
        assert tracker.snapshot()["last_gaps_by_instrument"]["FUT1"]["unrecovered"] is True
        assert tracker.observe("FUT1", "s1", first_sequence, exchange_timestamp_ns=day2)["status"] == "DUPLICATE"
        assert tracker.observe("FUT1", "s1", 999, exchange_timestamp_ns=day1)["status"] == "OUT_OF_ORDER"
        assert tracker.observe("FUT1", "s1", first_sequence + 1, exchange_timestamp_ns=day2)["status"] == "CONTIGUOUS"


def test_transport_accepts_equal_sequence_on_new_exchange_day():
    delivered = []
    transport = SharedIndexEventTransport(handler=lambda evt: delivered.append(evt.record.ltp),
                                          capacity_per_lane=16)
    transport.start()
    try:
        day1 = _ist_ns(2026, 12, 24, 15, 29)
        day2 = _ist_ns(2026, 12, 28, 9, 15)
        for stamp, sequence, price in ((day1, 100, 24000.0), (day2, 100, 24010.0),
                                       (day2, 101, 24020.0)):
            assert transport.enqueue_result(_fut_record(
                stamp, stamp, price, session_id="p:3:2:1", seq=sequence
            )) is TransportAdmission.ACCEPTED
    finally:
        transport.stop()
    assert delivered == [24000.0, 24010.0, 24020.0]
