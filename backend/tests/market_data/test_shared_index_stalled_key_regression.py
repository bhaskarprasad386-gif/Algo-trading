"""Deterministic stalled-receipt regression for the shared-index keyed scheduler.

No production sockets, database, timers or replay execution are involved.
"""
from queue import Empty
from time import monotonic_ns, time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_event_transport import MarketDataEvent, _KeyedLaneQueue


def _event(key: str, sequence: int) -> MarketDataEvent:
    record = MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", key),
        symbol=key,
        instrument_type=InstrumentType.FUTURE,
        timestamp_ns=time_ns() + sequence,
        provider_session_id="process:3:2:1",
        provider_sequence_number=sequence,
        ltp=100.0 + sequence,
        underlying="NIFTY",
    )
    return MarketDataEvent(
        lane="futures", partition=0, instrument_key=record.instrument.value,
        event_id=f"{key}-{sequence}", provider_session_id=record.provider_session_id,
        provider_sequence_number=sequence, feed_epoch="process:3:2:1",
        record=record, enqueued_at_ns=monotonic_ns(), owner_generation=1,
    )


def test_stalled_same_key_keeps_order_and_other_key_can_progress():
    queue = _KeyedLaneQueue(capacity=32, partitions=1, active_limit=2, batch_limit=4)
    first = _event("FUT-A", 1)
    queue.put_nowait(first)
    first_claim = queue.get(0.01)
    assert first_claim == (first,)
    for sequence in range(2, 12):
        queue.put_nowait(_event("FUT-A", sequence))
    independent = _event("FUT-B", 1)
    queue.put_nowait(independent)
    independent_claim = queue.get(0.01)
    assert independent_claim == (independent,)
    with pytest.raises(Empty):
        queue.get(0.001)
    snapshot = queue.diagnostics(monotonic_ns())
    assert snapshot["queue_depth"] == 10
    assert snapshot["active_keys"] == 2
    assert snapshot["active_events"] == 2
    queue.task_done(independent_claim)
    with pytest.raises(Empty):
        queue.get(0.001)
    queue.task_done(first_claim)
    sequences = []
    while queue.qsize():
        claim = queue.get(0.01)
        assert isinstance(claim, tuple)
        assert 1 <= len(claim) <= 4
        sequences.extend(item.provider_sequence_number for item in claim)
        queue.task_done(claim)
    assert sequences == list(range(2, 12))
    assert not queue.has_active_claims()
    assert queue.diagnostics(monotonic_ns())["queue_depth"] == 0


def test_stalled_key_queue_capacity_fails_closed_without_reordering():
    from queue import Full

    queue = _KeyedLaneQueue(capacity=2, partitions=1, active_limit=1, batch_limit=1)
    first = _event("FUT-A", 1)
    queue.put_nowait(first)
    assert queue.get(0.01) is first
    second = _event("FUT-A", 2)
    third = _event("FUT-A", 3)
    queue.put_nowait(second)
    queue.put_nowait(third)
    with pytest.raises(Full):
        queue.put_nowait(_event("FUT-A", 4))
    assert queue.qsize() == 2
    queue.task_done(first)
    assert queue.get(0.01) is second
    queue.task_done(second)
    assert queue.get(0.01) is third
    queue.task_done(third)
    assert queue.empty()
