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


def test_spool_commit_notification_bypasses_same_reservation_throttle(tmp_path):
    # Freeze only the hub's elapsed clock: periodic polling cannot escape its
    # one-second empty-reservation cooldown. A real SQLite commit must wake it.
    from unittest.mock import patch
    from app.market_data import shared_index_consumer_hub as hub_module

    journal = SharedIndexObservationJournal(
        str(tmp_path / "commit-wakeup.sqlite3"),
        spool_path=str(tmp_path / "commit-wakeup.spool"),
        spool_batch_wait_seconds=0.0,
    )
    hub = SharedIndexConsumerHub()
    entered, release, delivered = Event(), Event(), Event()
    seen = []
    original = journal._serialized_repository.write_observations_if_identity_absent_batch

    def blocked(rows):
        entered.set()
        assert release.wait(5.0)
        return original(rows)

    def callback(record):
        seen.append(record.instrument.token)
        delivered.set()

    hub.register_durable("commit-wakeup", callback, journal)
    try:
        with patch.object(hub_module, "monotonic_ns", lambda: 10_000_000_000):
            with patch.object(journal._serialized_repository,
                              "write_observations_if_identity_absent_batch", blocked):
                hub.start()
                assert _wait_for(lambda: hub.snapshot()["consumers"]["commit-wakeup"]["commit_wakeup_registered"])
                journal.start()
                record = _record("WAKEUP", 1_800_000_000_000_000_001)
                accepted, sequence = journal.admit_with_sequence(record)
                assert accepted and sequence is None  # spool fsync only
                assert entered.wait(3.0)  # allocator committed, SQLite row not yet committed
                assert _wait_for(lambda: hub.snapshot()["consumers"]["commit-wakeup"]["empty_replay_pages"] == 1)
                assert journal.commit_notification_state() == (0, 0)
                assert hub.publish(record) == {"commit-wakeup": True}
                assert not delivered.is_set()
                assert journal.load_consumer_checkpoint("commit-wakeup") == 0
                reserved = journal.latest_reserved_sequence()
                assert reserved > 0
                release.set()
                assert delivered.wait(2.0)
                assert _wait_for(lambda: journal.load_consumer_checkpoint("commit-wakeup") == reserved)
                metrics = hub.snapshot()["consumers"]["commit-wakeup"]
                assert metrics["commit_throttle_bypasses"] >= 1
                assert metrics["latest_local_committed_sequence"] == reserved
                assert journal.latest_reserved_sequence() == reserved
                assert seen == ["WAKEUP"]
        assert hub.stop(timeout=3.0)
        assert journal.snapshot()["commit_notifications"]["subscriber_count"] == 0
        assert journal.commit_notification_state() == (1, reserved)
    finally:
        release.set()
        hub.stop(timeout=3.0)
        journal.close(timeout=5.0)


def test_failed_sqlite_transaction_never_signals_commit_wakeup(tmp_path):
    from unittest.mock import patch

    journal = SharedIndexObservationJournal(
        str(tmp_path / "failed-notification.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    signal = Event()
    journal.register_commit_wakeup(signal)

    def fail(_rows):
        raise RuntimeError("injected pre-commit failure")

    try:
        with patch.object(journal._serialized_repository,
                          "write_observations_if_identity_absent_batch", fail):
            try:
                journal.admit_with_sequence(_record("FAIL", 1_800_000_000_000_000_002))
            except RuntimeError as exc:
                assert "injected pre-commit failure" in str(exc)
            else:
                raise AssertionError("failed SQLite transaction was acknowledged")
        assert journal.latest_reserved_sequence() > 0
        assert journal.commit_notification_state() == (0, 0)
        assert not signal.is_set()
        assert journal.replay_all_arrivals_page()["events"] == ()
    finally:
        journal.unregister_commit_wakeup(signal)
        assert journal.snapshot()["commit_notifications"]["subscriber_count"] == 0
        journal.close(timeout=5.0)


def test_projection_wait_phase_and_checkpoint_are_independently_observable(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "projection-phases.sqlite3"), admission_batch_wait_seconds=0.0,
    )
    hub = SharedIndexConsumerHub()
    entered, release = Event(), Event()
    checkpoint_entered, checkpoint_release = Event(), Event()
    from unittest.mock import patch
    original = journal.save_consumer_checkpoint

    def project(records, cancelled):
        assert len(records) == 3
        entered.set()
        while not release.wait(0.01):
            if cancelled():
                raise RuntimeError("cancelled")

    def blocked_checkpoint(name, sequence):
        checkpoint_entered.set()
        assert checkpoint_release.wait(3.0)
        return original(name, sequence)

    try:
        sequences = _admit(journal, 3)
        hub.register_durable("projector", lambda _record: None, journal,
                             projection_callback=project, page_size=3)
        with patch.object(journal, "save_consumer_checkpoint", blocked_checkpoint):
            hub.start()
            assert entered.wait(2.0)
            assert _wait_for(lambda: hub.snapshot()["consumers"]["projector"]["phase_age_ns"] > 0)
            pending = hub.snapshot()["consumers"]["projector"]
            assert pending["phase"] == "PROJECTION_MATERIALIZATION"
            assert pending["projection_pending_records"] == 3
            assert pending["checkpoint_sequence"] == 0
            release.set()
            assert checkpoint_entered.wait(2.0)
            assert hub.snapshot()["consumers"]["projector"]["phase"] == "CHECKPOINT_COMMIT"
            assert journal.load_consumer_checkpoint("projector") == 0
            checkpoint_release.set()
            assert _wait_for(lambda: journal.load_consumer_checkpoint("projector") == sequences[-1])
            assert hub.snapshot()["consumers"]["projector"]["last_projection_duration_ns"] > 0
        assert hub.stop(timeout=3.0)
        assert journal.snapshot()["commit_notifications"]["subscriber_count"] == 0
    finally:
        release.set()
        checkpoint_release.set()
        hub.stop(timeout=3.0)
        journal.close(timeout=5.0)


def test_unexpected_durable_worker_exit_is_fenced_and_recovers_from_checkpoint(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "worker-exit.sqlite3"), admission_batch_wait_seconds=0.0,
    )
    hub = SharedIndexConsumerHub()
    attempts = []

    def callback(record):
        attempts.append(record.instrument.token)
        if len(attempts) == 1:
            raise SystemExit("injected worker termination")

    try:
        sequences = _admit(journal, 2)
        hub.register_durable("worker-exit", callback, journal)
        hub.start()
        assert _wait_for(lambda: (
            hub.snapshot()["consumers"]["worker-exit"]["status"] == "FAILED"
            and not hub.snapshot()["consumers"]["worker-exit"]["worker_alive"]
        ))
        failed = hub.snapshot()["consumers"]["worker-exit"]
        assert failed["unexpected_worker_exits"] == 1
        assert failed["checkpoint_sequence"] == 0
        assert journal.load_consumer_checkpoint("worker-exit") == 0
        assert journal.snapshot()["commit_notifications"]["subscriber_count"] == 0
        assert hub.recover("worker-exit")
        assert _wait_for(lambda: journal.load_consumer_checkpoint("worker-exit") == sequences[-1])
        assert attempts == ["91000", "91000", "91001"]
        assert hub.snapshot()["consumers"]["worker-exit"]["recoveries"] == 1
        assert hub.stop(timeout=3.0)
        assert journal.snapshot()["commit_notifications"]["subscriber_count"] == 0
    finally:
        hub.stop(timeout=3.0)
        journal.close(timeout=5.0)


def test_projection_guard_fences_fully_filtered_page_before_checkpoint(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "projection-guard.sqlite3"), admission_batch_wait_seconds=0.0,
    )
    hub = SharedIndexConsumerHub()
    retired = Event()
    projected = []

    def guard():
        if retired.is_set():
            raise RuntimeError("projection attachment retired")

    def filter_and_rotate(_record):
        # A roster transition can cause every row to be filtered. It must not
        # let the retired consumer checkpoint a never-materialized page.
        retired.set()
        return False

    try:
        sequences = _admit(journal, 2)
        hub.register_durable(
            "guarded", lambda _record: None, journal, page_size=2,
            record_filter=filter_and_rotate,
            projection_callback=lambda records, _cancelled: projected.extend(records),
            projection_guard=guard,
        )
        hub.start()
        assert _wait_for(lambda: (
            hub.snapshot()["consumers"]["guarded"]["status"] == "FAILED"
            and not hub.snapshot()["consumers"]["guarded"]["worker_alive"]
        ))
        assert projected == []
        assert journal.load_consumer_checkpoint("guarded") == 0
        assert hub.unregister("guarded")
        # The replacement attachment can replay the entire unacknowledged page.
        hub.register_durable(
            "guarded", lambda _record: None, journal, page_size=2,
            projection_callback=lambda records, _cancelled: projected.extend(records),
        )
        assert _wait_for(lambda: journal.load_consumer_checkpoint("guarded") == sequences[-1])
        assert [record.instrument.token for record in projected] == ["91000", "91001"]
    finally:
        hub.stop(timeout=3.0)
        journal.close(timeout=5.0)
