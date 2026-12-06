"""Real-SQLite integration coverage for durable Shared Runner consumers.

These tests exercise the transport boundary after journal admission: independent
consumer cursors, failure isolation, recovery, and process-style hub recreation.
"""
from threading import Event
from time import sleep

from app.market_data.contracts import (
    InstrumentKey, InstrumentType, MarketDataRecord,
)
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


def _wait_for(predicate, timeout=4.0):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        sleep(0.005)
    return bool(predicate())


def _record(token: str, timestamp_ns: int) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", token),
        symbol=f"TEST-{token}",
        instrument_type=InstrumentType.FUTURE,
        timestamp_ns=timestamp_ns,
        timeframe="tick",
        ltp=100.0 + timestamp_ns,
    )


def _admit(journal, count=6):
    sequences = []
    for index in range(count):
        accepted, sequence = journal.admit_with_sequence(
            _record(str(91000 + index), 1_800_000_000_000_000_000 + index)
        )
        assert accepted is True
        sequences.append(sequence)
    return sequences


def test_real_journal_durable_consumers_have_independent_filtered_checkpoints(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "consumer-hub-integration.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    try:
        sequences = _admit(journal, 6)
        left_seen, right_seen = [], []
        left_done, right_done = Event(), Event()
        hub = SharedIndexConsumerHub()
        hub.register_durable(
            "nifty-reader",
            lambda record: (left_seen.append(record.instrument.token),
                            left_done.set() if len(left_seen) == 3 else None),
            journal,
            page_size=2,
            record_filter=lambda record: int(record.instrument.token) % 2 == 0,
        )
        hub.register_durable(
            "banknifty-reader",
            lambda record: (right_seen.append(record.instrument.token),
                            right_done.set() if len(right_seen) == 3 else None),
            journal,
            page_size=3,
            record_filter=lambda record: int(record.instrument.token) % 2 == 1,
        )
        hub.start()
        try:
            assert left_done.wait(4.0)
            assert right_done.wait(4.0)
            assert _wait_for(lambda: all(
                hub.snapshot()["consumers"][name]["checkpoint_sequence"] == sequences[-1]
                for name in ("nifty-reader", "banknifty-reader")
            ))
            assert left_seen == ["91000", "91002", "91004"]
            assert right_seen == ["91001", "91003", "91005"]
            state = hub.snapshot()["consumers"]
            assert state["nifty-reader"]["filtered"] == 3
            assert state["banknifty-reader"]["filtered"] == 3
            assert state["nifty-reader"]["processed"] == 6
            assert state["banknifty-reader"]["processed"] == 6
            assert journal.load_consumer_checkpoint("nifty-reader") == sequences[-1]
            assert journal.load_consumer_checkpoint("banknifty-reader") == sequences[-1]
        finally:
            assert hub.stop(timeout=3.0)
    finally:
        journal.close(timeout=5.0)


def test_real_journal_failure_isolated_recovery_replays_only_failed_consumers_suffix(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "consumer-hub-recovery.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    try:
        sequences = _admit(journal, 5)
        failing_attempts, healthy_seen = [], []
        healthy_done, recovered_done = Event(), Event()
        hub = SharedIndexConsumerHub()
        def flaky(record):
            failing_attempts.append(record.instrument.token)
            if len(failing_attempts) == 2:
                raise RuntimeError("injected callback failure")
            if len(failing_attempts) >= 6:
                recovered_done.set()

        hub.register_durable("flaky-reader", flaky, journal, page_size=2)
        hub.register_durable(
            "healthy-reader",
            lambda record: (healthy_seen.append(record.instrument.token),
                            healthy_done.set() if len(healthy_seen) == 5 else None),
            journal,
            page_size=1,
        )
        hub.start()
        try:
            assert _wait_for(lambda: hub.snapshot()["consumers"]["flaky-reader"]["status"] == "FAILED")
            failed_state = hub.snapshot()["consumers"]["flaky-reader"]
            assert failed_state["checkpoint_sequence"] == sequences[0]
            assert journal.load_consumer_checkpoint("flaky-reader") == sequences[0]
            assert healthy_done.wait(4.0)
            assert healthy_seen == [str(91000 + i) for i in range(5)]
            assert journal.load_consumer_checkpoint("healthy-reader") == sequences[-1]

            assert hub.recover("flaky-reader") is True
            assert recovered_done.wait(4.0)
            assert _wait_for(lambda: journal.load_consumer_checkpoint("flaky-reader") == sequences[-1])
            # The failed second record is delivered again; successful first
            # record is not replayed because its checkpoint was committed.
            assert failing_attempts == ["91000", "91001", "91001", "91002", "91003", "91004"]
            state = hub.snapshot()["consumers"]["flaky-reader"]
            assert state["recoveries"] == 1
            assert state["processed"] == 5
            assert state["checkpoint_sequence"] == sequences[-1]
        finally:
            assert hub.stop(timeout=3.0)
    finally:
        journal.close(timeout=5.0)


def test_real_journal_hub_recreation_resumes_after_durable_checkpoint(tmp_path):
    path = tmp_path / "consumer-hub-restart.sqlite3"
    journal = SharedIndexObservationJournal(str(path), admission_batch_wait_seconds=0.0)
    try:
        sequences = _admit(journal, 4)
        first_seen, first_done = [], Event()
        first = SharedIndexConsumerHub()
        def pause_after_two(record):
            first_seen.append(record.instrument.token)
            if len(first_seen) == 2:
                first_done.set()
                raise RuntimeError("simulate worker termination after second callback")
        first.register_durable("restartable-reader", pause_after_two, journal, page_size=2)
        first.start()
        try:
            assert _wait_for(lambda: first.snapshot()["consumers"]["restartable-reader"]["status"] == "FAILED")
            assert first_done.is_set()
            assert journal.load_consumer_checkpoint("restartable-reader") == sequences[0]
        finally:
            assert first.stop(timeout=3.0)

        resumed_seen, resumed_done = [], Event()
        second = SharedIndexConsumerHub()
        second.register_durable(
            "restartable-reader",
            lambda record: (resumed_seen.append(record.instrument.token),
                            resumed_done.set() if len(resumed_seen) == 3 else None),
            journal,
            page_size=1,
        )
        second.start()
        try:
            assert resumed_done.wait(4.0)
            assert resumed_seen == ["91001", "91002", "91003"]
            assert _wait_for(lambda: journal.load_consumer_checkpoint("restartable-reader") == sequences[-1])
            assert second.snapshot()["consumers"]["restartable-reader"]["processed"] == 3
        finally:
            assert second.stop(timeout=3.0)
    finally:
        journal.close(timeout=5.0)
