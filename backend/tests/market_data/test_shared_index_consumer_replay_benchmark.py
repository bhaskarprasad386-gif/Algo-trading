"""Replay throughput, page sizing, and durable-backlog isolation benchmarks.

The tests record measured rates and durations but intentionally avoid absolute
throughput thresholds so CI hardware variance cannot create false failures.
"""
from threading import Event
from time import monotonic, sleep

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


def _wait_for(predicate, timeout=8.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(0.005)
    return bool(predicate())


def _seed(journal, count):
    sequences = []
    base = 1_800_000_000_000_000_000
    for index in range(count):
        record = MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", "BENCHMARK"),
            symbol="NIFTY-BENCHMARK-FUT",
            instrument_type=InstrumentType.FUTURE,
            timestamp_ns=base + index + 1,
            timeframe="tick",
            ltp=25000.0 + index,
        )
        accepted, sequence = journal.admit_with_sequence(record)
        assert accepted is True
        sequences.append(sequence)
    return sequences


@pytest.mark.parametrize("page_size", [1, 8, 32, 128])
def test_durable_replay_page_size_sweep_records_throughput_and_page_cost(tmp_path, page_size):
    total = 128
    journal = SharedIndexObservationJournal(
        str(tmp_path / f"replay-page-{page_size}.sqlite3"),
        admission_batch_size=32,
        admission_batch_wait_seconds=0.001,
    )
    try:
        sequences = _seed(journal, total)
        seen = []
        completed = Event()
        hub = SharedIndexConsumerHub()
        hub.register_durable(
            f"page-{page_size}",
            lambda record: (seen.append(record.ltp),
                            completed.set() if len(seen) == total else None),
            journal,
            page_size=page_size,
        )
        started = monotonic()
        hub.start()
        try:
            assert completed.wait(8.0)
            assert _wait_for(lambda: (
                hub.snapshot()["consumers"][f"page-{page_size}"]["checkpoint_sequence"]
                == sequences[-1]
            ))
            elapsed = monotonic() - started
            state = hub.snapshot()["consumers"][f"page-{page_size}"]
            assert len(seen) == total
            assert state["replay_rows"] == total
            assert state["processed"] == total
            assert state["checkpoint_sequence"] == sequences[-1]
            assert state["replay_pages"] >= (total + page_size - 1) // page_size
            assert state["last_replay_duration_ns"] > 0
            assert state["total_replay_duration_ns"] >= state["last_replay_duration_ns"]
            assert state["last_record_commit_duration_ns"] > 0
            assert state["max_record_commit_duration_ns"] >= state["last_record_commit_duration_ns"]
            # Persist observations for benchmark reporting without machine-specific gates.
            measured_records_per_second = total / max(elapsed, 1e-9)
            assert measured_records_per_second > 0
            assert state["replay_records_per_second"] > 0
        finally:
            assert hub.stop(timeout=4.0)
    finally:
        journal.close(timeout=5.0)


def test_slow_durable_consumer_backlog_does_not_throttle_fast_peer(tmp_path):
    total = 160
    journal = SharedIndexObservationJournal(
        str(tmp_path / "slow-peer-backlog.sqlite3"),
        admission_batch_size=32,
        admission_batch_wait_seconds=0.001,
    )
    try:
        sequences = _seed(journal, total)
        slow_entered, release_slow, fast_done, slow_done = (
            Event(), Event(), Event(), Event()
        )
        fast_seen, slow_seen = [], []
        hub = SharedIndexConsumerHub(default_capacity=1)

        def slow_callback(record):
            slow_seen.append(record.ltp)
            if len(slow_seen) == 1:
                slow_entered.set()
                release_slow.wait(5.0)
            if len(slow_seen) == total:
                slow_done.set()

        def fast_callback(record):
            fast_seen.append(record.ltp)
            if len(fast_seen) == total:
                fast_done.set()

        hub.register_durable("slow-durable", slow_callback, journal, page_size=8)
        hub.register_durable("fast-durable", fast_callback, journal, page_size=32)
        hub.start()
        try:
            assert slow_entered.wait(3.0)
            assert fast_done.wait(6.0)
            assert _wait_for(lambda: (
                hub.snapshot()["consumers"]["fast-durable"]["checkpoint_sequence"]
                == sequences[-1]
            ))
            fast_state = hub.snapshot()["consumers"]["fast-durable"]
            slow_state = hub.snapshot()["consumers"]["slow-durable"]
            assert len(fast_seen) == total
            assert fast_state["checkpoint_sequence"] == sequences[-1]
            assert slow_state["checkpoint_sequence"] < sequences[-1]
            # Durable consumers keep backlog in the journal, not in their bounded
            # notification queue; the blocked reader cannot grow an unbounded queue.
            assert fast_state["queue_depth"] == 0
            assert slow_state["queue_depth"] == 0
            assert fast_state["queue_capacity"] == 1
            assert slow_state["queue_capacity"] == 1

            release_slow.set()
            assert slow_done.wait(6.0)
            assert _wait_for(lambda: (
                hub.snapshot()["consumers"]["slow-durable"]["checkpoint_sequence"]
                == sequences[-1]
            ))
            assert len(slow_seen) == total
            assert slow_seen == fast_seen
            final = hub.snapshot()["consumers"]
            assert final["slow-durable"]["replay_rows"] == total
            assert final["fast-durable"]["replay_rows"] == total
        finally:
            release_slow.set()
            assert hub.stop(timeout=4.0)
    finally:
        journal.close(timeout=5.0)
