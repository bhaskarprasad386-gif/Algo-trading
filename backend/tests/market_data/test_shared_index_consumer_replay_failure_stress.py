"""Durable replay failure/recovery and shutdown stress verification.

No fixed throughput SLA is imposed here. Assertions cover ordering, checkpoint
safety, bounded recovery, and restart continuation against real SQLite storage.
"""
from threading import Event
from time import monotonic, sleep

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


def _seed(journal, count, token_base=92000):
    sequences = []
    base = 1_800_000_100_000_000_000
    for index in range(count):
        record = MarketDataRecord(
            instrument=InstrumentKey("NFO", "NFO", str(token_base + index)),
            symbol=f"REPLAY-STRESS-{index}",
            instrument_type=InstrumentType.FUTURE,
            timestamp_ns=base + index + 1,
            timeframe="tick",
            ltp=26000.0 + index,
        )
        accepted, sequence = journal.admit_with_sequence(record)
        assert accepted is True
        sequences.append(sequence)
    return sequences


def test_large_durable_backlog_survives_multiple_callback_failures_and_recovery(tmp_path):
    total = 40
    journal = SharedIndexObservationJournal(
        str(tmp_path / "multi-failure-replay.sqlite3"),
        admission_batch_size=16,
        admission_batch_wait_seconds=0.001,
    )
    try:
        sequences = _seed(journal, total)
        failure_indexes = (7, 19, 31)
        failure_tokens = {str(92000 + index) for index in failure_indexes}
        failed_once = set()
        attempts = []
        completed = Event()

        def callback(record):
            token = record.instrument.token
            attempts.append(token)
            if token in failure_tokens and token not in failed_once:
                failed_once.add(token)
                raise RuntimeError(f"injected transient failure for {token}")
            if len([value for value in attempts if value not in failure_tokens or value in failed_once]) >= total:
                # Completion is confirmed independently by the final checkpoint below.
                completed.set()

        hub = SharedIndexConsumerHub()
        hub.register_durable("stress-reader", callback, journal, page_size=6)
        hub.start()
        try:
            for failure_number, index in enumerate(failure_indexes, start=1):
                assert _wait_for(lambda: (
                    hub.snapshot()["consumers"]["stress-reader"]["status"] == "FAILED"
                ))
                state = hub.snapshot()["consumers"]["stress-reader"]
                assert state["checkpoint_sequence"] == sequences[index - 1]
                assert journal.load_consumer_checkpoint("stress-reader") == sequences[index - 1]
                assert state["processed"] == index
                assert hub.recover("stress-reader") is True
                assert hub.snapshot()["consumers"]["stress-reader"]["recoveries"] == failure_number

            assert _wait_for(lambda: (
                journal.load_consumer_checkpoint("stress-reader") == sequences[-1]
            ))
            state = hub.snapshot()["consumers"]["stress-reader"]
            assert state["status"] == "RUNNING"
            assert state["processed"] == total
            assert state["replay_rows"] == total
            assert state["errors"] == len(failure_indexes)
            assert state["recoveries"] == len(failure_indexes)
            assert len(attempts) == total + len(failure_indexes)
            expected = [str(92000 + index) for index in range(total)]
            actual_success_order = []
            seen_counts = {}
            for token in attempts:
                seen_counts[token] = seen_counts.get(token, 0) + 1
                if token not in failure_tokens or seen_counts[token] > 1:
                    actual_success_order.append(token)
            assert actual_success_order == expected
            assert all(seen_counts[token] == 2 for token in failure_tokens)
            assert all(
                seen_counts[str(92000 + index)] == 1
                for index in range(total) if index not in failure_indexes
            )
        finally:
            assert hub.stop(timeout=4.0)
    finally:
        journal.close(timeout=5.0)


def test_durable_shutdown_during_callback_commits_only_completed_record_and_restart_resumes(tmp_path):
    path = tmp_path / "shutdown-restart-durable-replay.sqlite3"
    journal = SharedIndexObservationJournal(str(path), admission_batch_wait_seconds=0.0)
    try:
        sequences = _seed(journal, 4, token_base=93000)
        entered, release = Event(), Event()
        first_seen = []

        def blocked_callback(record):
            first_seen.append(record.instrument.token)
            if len(first_seen) == 1:
                entered.set()
                assert release.wait(5.0)

        first = SharedIndexConsumerHub()
        first.register_durable("shutdown-reader", blocked_callback, journal, page_size=2)
        first.start()
        assert entered.wait(3.0)
        assert first.stop(timeout=0.01) is False
        try:
            first.start()
        except RuntimeError as exc:
            assert "still draining" in str(exc)
        else:
            raise AssertionError("hub restarted while prior callback generation was still active")

        release.set()
        assert _wait_for(lambda: (
            not first.snapshot()["consumers"]["shutdown-reader"]["worker_alive"]
        ))
        assert journal.load_consumer_checkpoint("shutdown-reader") == sequences[0]
        assert first_seen == ["93000"]

        resumed_seen, resumed_done = [], Event()
        second = SharedIndexConsumerHub()
        second.register_durable(
            "shutdown-reader",
            lambda record: (resumed_seen.append(record.instrument.token),
                            resumed_done.set() if len(resumed_seen) == 3 else None),
            journal,
            page_size=1,
        )
        second.start()
        try:
            assert resumed_done.wait(5.0)
            assert resumed_seen == ["93001", "93002", "93003"]
            assert _wait_for(lambda: (
                journal.load_consumer_checkpoint("shutdown-reader") == sequences[-1]
            ))
            state = second.snapshot()["consumers"]["shutdown-reader"]
            assert state["processed"] == 3
            assert state["checkpoint_sequence"] == sequences[-1]
        finally:
            assert second.stop(timeout=4.0)
    finally:
        release.set()
        journal.close(timeout=5.0)
