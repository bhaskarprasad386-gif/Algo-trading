from dataclasses import replace
import fcntl
from threading import Barrier, Event, Thread
from time import time_ns

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog
from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal, _enable_sqlite_wal


def _record(token: str, timestamp_ns: int) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", token),
        symbol=f"NIFTY{token}",
        instrument_type=InstrumentType.OPTION,
        timestamp_ns=timestamp_ns,
        ltp=125.0,
        oi=1000,
        volume=500,
        underlying="NIFTY",
        expiry="2026-12-03",
        strike=25000.0,
        option_type=OptionType.CALL,
        lot_size=65,
    )



def test_concurrent_durable_admission_batches_records_and_preserves_arrival_replay(tmp_path):
    path = tmp_path / "batched-admission.sqlite3"
    journal = SharedIndexObservationJournal(
        str(path), queue_capacity=128,
        admission_batch_size=32,
        admission_batch_wait_seconds=0.05,
    )
    base = time_ns()
    records = [_record("707", base + index + 1) for index in range(24)]
    barrier = Barrier(len(records))
    results = [None] * len(records)
    errors = []

    def admit_one(index):
        try:
            barrier.wait(timeout=2.0)
            results[index] = journal.admit(records[index])
        except Exception as exc:
            errors.append(exc)

    workers = [
        Thread(target=admit_one, args=(index,))
        for index in range(len(records))
    ]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        assert all(result is True for result in results)
        snapshot = journal.snapshot()["admission"]
        assert snapshot["records"] == len(records)
        assert snapshot["inserted"] == len(records)
        assert snapshot["writer_failed"] is False
        assert snapshot["max_batch_size"] > 1
        assert snapshot["batches"] < len(records)

        replay = journal.replay_arrivals_page(
            instrument=records[0].instrument.value, limit=100,
        )
        events = replay["events"]
        assert len(events) == len(records)
        sequences = [event.sequence for event in events]
        assert sequences == sorted(sequences)
        assert len(set(sequences)) == len(records)
    finally:
        journal.close(timeout=5.0)


def test_durable_admission_batches_do_not_cross_daily_shard_transactions(tmp_path):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    ist = ZoneInfo("Asia/Kolkata")
    today = datetime.now(ist).replace(hour=10, minute=0, second=0, microsecond=0)
    older_day = today - timedelta(days=1)
    timestamps = [
        int((older_day if index % 2 == 0 else today).timestamp()) * 1_000_000_000 + index
        for index in range(12)
    ]
    journal = SharedIndexObservationJournal(
        str(tmp_path / "mixed-day-batches.sqlite3"),
        admission_batch_size=32,
        admission_batch_wait_seconds=0.01,
    )
    records = [_record("808", timestamp) for timestamp in timestamps]
    try:
        # Concurrent arrival order may differ from source-time order. The
        # writer must split batches at shard boundaries without deadlocking
        # or allowing a higher arrival sequence to commit first.
        barrier = Barrier(len(records))
        results = [None] * len(records)
        workers = []
        for index, record in enumerate(records):
            worker = Thread(
                target=lambda i=index, value=record: (
                    barrier.wait(timeout=2.0),
                    results.__setitem__(i, journal.admit(value)),
                )
            )
            workers.append(worker)
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
        assert all(not worker.is_alive() for worker in workers)
        assert all(result is True for result in results)
        replay = journal.replay_arrivals_page(
            instrument=records[0].instrument.value, limit=100,
        )
        assert len(replay["events"]) == len(records)
        sequences = [event.sequence for event in replay["events"]]
        assert sequences == sorted(sequences)
        assert len(journal.repository.catalog.shard_paths()) == 2
    finally:
        journal.close(timeout=5.0)



def test_batched_admission_deduplicates_provider_sequence_across_source_timestamps(tmp_path):
    from threading import Barrier

    journal = SharedIndexObservationJournal(
        str(tmp_path / "batched-provider-dedup.sqlite3"),
        admission_batch_size=8,
        admission_batch_wait_seconds=0.05,
    )
    first = replace(
        _record("909", time_ns()),
        provider_session_id="batch-session",
        provider_sequence_number=17,
    )
    retransmission = replace(
        first,
        timestamp_ns=first.timestamp_ns + 1_000_000,
        ltp=129.0,
    )
    barrier = Barrier(2)
    results = []

    def submit(record):
        barrier.wait(timeout=2.0)
        results.append((record.ltp, journal.admit(record)))

    workers = [Thread(target=submit, args=(record,)) for record in (first, retransmission)]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
        assert all(not worker.is_alive() for worker in workers)
        assert sorted(result for _ltp, result in results) == [False, True]
        snapshot = journal.snapshot()["admission"]
        assert snapshot["inserted"] == 1
        assert snapshot["duplicates"] == 1
        replay = journal.replay_arrivals_page(
            instrument=first.instrument.value, limit=10,
        )
        assert len(replay["events"]) == 1
        winning_ltp = next(ltp for ltp, accepted in results if accepted)
        assert replay["events"][0].payload["ltp"] == winning_ltp
    finally:
        journal.close(timeout=5.0)


def test_batched_admission_failure_releases_waiters_and_fails_closed(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "batched-admission-failure.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )

    def fail_batch(_observations):
        raise RuntimeError("simulated batch transaction failure")

    monkeypatch.setattr(
        journal.repository.catalog,
        "ingest_observations_if_identity_absent_batch",
        fail_batch,
    )
    record = _record("910", time_ns())
    try:
        try:
            journal.admit(record)
        except RuntimeError as exc:
            assert "simulated batch transaction failure" in str(exc)
        else:
            raise AssertionError("batch transaction failure must reach the caller")
        snapshot = journal.snapshot()["admission"]
        assert snapshot["writer_failed"] is True
        assert "simulated batch transaction failure" in snapshot["writer_error"]
        try:
            journal.admit(replace(record, timestamp_ns=record.timestamp_ns + 1))
        except RuntimeError as exc:
            assert "durable admission writer failed" in str(exc)
        else:
            raise AssertionError("failed admission writer must reject later callbacks")
    finally:
        journal.close(timeout=5.0)


def test_state_observer_receives_every_accepted_event_without_regressing_latest():
    observed = []
    state = SharedIndexMarketDataState(observe=observed.append)
    newest = _record("101", time_ns())
    delayed = _record("101", newest.timestamp_ns - 10_000_000_000)

    assert state.on_record(newest) is True
    assert state.on_record(delayed) is True

    assert observed == [newest, delayed]
    assert state.latest(newest.instrument.value) is newest
    assert state.snapshot()["delayed_ticks_processed"] == 1
    assert state.snapshot()["observation_callback_errors"] == 0


def test_slow_observer_does_not_hold_state_lock_and_observer_order_is_preserved():
    entered = Event()
    release = Event()
    read_completed = Event()
    observed = []

    def observer(record):
        observed.append(record)
        if len(observed) == 1:
            entered.set()
            assert release.wait(timeout=2.0)

    state = SharedIndexMarketDataState(observe=observer)
    first = _record("151", time_ns())
    second = _record("151", first.timestamp_ns + 1_000_000)

    first_thread = Thread(target=state.on_record, args=(first,))
    first_thread.start()
    assert entered.wait(timeout=1.0)

    # A state read must complete while the journal observer is deliberately
    # blocked; the second observer callback remains ordered behind the first.
    reader = Thread(target=lambda: (state.latest(first.instrument.value), read_completed.set()))
    reader.start()
    assert read_completed.wait(timeout=0.5)

    second_thread = Thread(target=state.on_record, args=(second,))
    second_thread.start()
    release.set()

    first_thread.join(timeout=1.0)
    second_thread.join(timeout=1.0)
    reader.join(timeout=1.0)
    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    assert observed == [first, second]


def test_shared_index_observation_journal_recovers_delayed_and_current_ticks_after_restart(tmp_path):
    path = tmp_path / "shared-observations.sqlite3"
    journal = SharedIndexObservationJournal(
        str(path),
        queue_capacity=8,
        batch_size=2,
        flush_seconds=0.02,
        put_timeout_seconds=0.5,
    )
    journal.start()
    newest = _record("202", time_ns())
    delayed = _record("202", newest.timestamp_ns - 20_000_000_000)

    assert journal.submit(newest) is True
    assert journal.submit(delayed) is True

    # Shutdown drains the asynchronous writer before a new process/session
    # opens the same journal path for recovery replay.
    journal.close(timeout=2.0)

    recovered = SharedIndexObservationJournal(str(path))
    try:
        replay_page = recovered.replay(instrument=newest.instrument.value, limit=1)
        assert [row.timestamp_ns for row in replay_page] == [delayed.timestamp_ns]
        replay_next = recovered.replay(
            instrument=newest.instrument.value,
            after_timestamp_ns=replay_page[-1].timestamp_ns,
            limit=1,
        )
        assert [row.timestamp_ns for row in replay_next] == [newest.timestamp_ns]
    finally:
        recovered.close(timeout=2.0)

    catalog = DailyMarketDataShardCatalog(path)
    try:
        rows = catalog.records(
            source="shared-index-runner",
            instrument=newest.instrument.value,
            timeframe="tick",
        )
        assert [row.timestamp_ns for row in rows] == [
            delayed.timestamp_ns,
            newest.timestamp_ns,
        ]
        assert all(row.payload["journal_received_at_ns"] > 0 for row in rows)
        assert all(row.payload["oi"] == 1000 for row in rows)
    finally:
        catalog.close()


def test_queue_overflow_uses_synchronous_durable_fallback(tmp_path, monkeypatch):
    path = tmp_path / "overflow-observations.sqlite3"
    journal = SharedIndexObservationJournal(
        str(path),
        queue_capacity=1,
        batch_size=1,
        flush_seconds=0.02,
        put_timeout_seconds=0.1,
    )
    journal.start()
    record = _record("303", time_ns())

    def full_queue(*args, **kwargs):
        raise TimeoutError("critical market-data ingestion queue is full")

    monkeypatch.setattr(journal.ingestor, "submit_historical", full_queue)
    try:
        assert journal.submit(record) is True
        assert journal.snapshot()["overflow_fallback_writes"] == 1
    finally:
        journal.close(timeout=2.0)

    catalog = DailyMarketDataShardCatalog(path)
    try:
        rows = catalog.records(
            source="shared-index-runner",
            instrument=record.instrument.value,
            timeframe="tick",
        )
        assert len(rows) == 1
        assert rows[0].timestamp_ns == record.timestamp_ns
        assert rows[0].payload["ltp"] == record.ltp
    finally:
        catalog.close()


def test_journal_preserves_distinct_updates_with_same_source_timestamp(tmp_path):
    path = tmp_path / "same-timestamp-observations.sqlite3"
    journal = SharedIndexObservationJournal(str(path), queue_capacity=8, batch_size=2)
    journal.start()
    timestamp_ns = time_ns()
    first = _record("404", timestamp_ns)
    second = replace(first, ltp=126.0)

    try:
        assert journal.submit(first) is True
        assert journal.submit(second) is True
    finally:
        journal.close(timeout=2.0)

    catalog = DailyMarketDataShardCatalog(path)
    try:
        rows = catalog.records(
            source="shared-index-runner",
            instrument=first.instrument.value,
            timeframe="tick",
        )
        assert len(rows) == 2
        assert [row.timestamp_ns for row in rows] == [timestamp_ns, timestamp_ns]
        assert len({row.sequence for row in rows}) == 2
        assert [row.payload["ltp"] for row in rows] == [125.0, 126.0]
    finally:
        catalog.close()


def test_replay_pages_resume_inside_same_source_timestamp_using_composite_cursor(tmp_path):
    path = tmp_path / "same-timestamp-pages.sqlite3"
    journal = SharedIndexObservationJournal(str(path), queue_capacity=8, batch_size=3)
    journal.start()
    timestamp_ns = time_ns()
    records = [
        _record("505", timestamp_ns),
        replace(_record("505", timestamp_ns), ltp=126.0),
        replace(_record("505", timestamp_ns), ltp=127.0),
    ]
    try:
        for record in records:
            assert journal.submit(record) is True
    finally:
        journal.close(timeout=2.0)

    recovered = SharedIndexObservationJournal(str(path))
    try:
        first = recovered.replay_page(instrument=records[0].instrument.value, limit=1)
        assert [row.payload["ltp"] for row in first["events"]] == [125.0]
        assert first["next_cursor"] == {
            "timestamp_ns": timestamp_ns,
            "sequence": first["events"][-1].sequence,
        }

        second = recovered.replay_page(
            instrument=records[0].instrument.value,
            after_timestamp_ns=first["next_cursor"]["timestamp_ns"],
            after_sequence=first["next_cursor"]["sequence"],
            limit=1,
        )
        assert [row.payload["ltp"] for row in second["events"]] == [126.0]

        third = recovered.replay_page(
            instrument=records[0].instrument.value,
            after_timestamp_ns=second["next_cursor"]["timestamp_ns"],
            after_sequence=second["next_cursor"]["sequence"],
            limit=1,
        )
        assert [row.payload["ltp"] for row in third["events"]] == [127.0]
        assert third["next_cursor"]["timestamp_ns"] == timestamp_ns
    finally:
        recovered.close(timeout=2.0)



def test_cache_publish_failure_does_not_strand_observer_ticket(monkeypatch):
    import app.market_data.shared_index_market_data_state as state_module

    observed = []
    state = SharedIndexMarketDataState(observe=observed.append)
    first = _record("606", time_ns())
    second = _record("606", first.timestamp_ns + 1_000_000)

    def fail_cache(_record):
        raise RuntimeError("simulated cache write failure")

    monkeypatch.setattr(state_module, "put_market_data_record", fail_cache)

    assert state.on_record(first) is True
    assert state.on_record(second) is True
    assert observed == [first, second]
    assert state.snapshot()["cache_publish_errors"] == 2
    assert state.snapshot()["observation_callback_errors"] == 0


def test_atomic_callback_identity_survives_restart_and_rejects_duplicate(tmp_path):
    from app.backtesting.historical_catalog import HistoricalRecord

    path = tmp_path / "callback-identity.sqlite3"
    timestamp_ns = time_ns()
    record = _record("707", timestamp_ns)
    event = HistoricalRecord(
        source="shared-index-runner", instrument=record.instrument.value,
        timeframe="tick", timestamp_ns=timestamp_ns, sequence=1,
        payload=record.as_dict(),
    )
    catalog = DailyMarketDataShardCatalog(path)
    assert catalog.ingest_observation_if_identity_absent(
        event, receive_identity_ns=timestamp_ns + 10, ingested_at_ns=timestamp_ns + 20
    ) is True
    catalog.close()

    recovered = DailyMarketDataShardCatalog(path)
    try:
        assert recovered.ingest_observation_if_identity_absent(
            event, receive_identity_ns=timestamp_ns + 10, ingested_at_ns=timestamp_ns + 30
        ) is False
        assert recovered.ingest_observation_if_identity_absent(
            replace(event, sequence=2), receive_identity_ns=timestamp_ns + 11,
            ingested_at_ns=timestamp_ns + 30
        ) is True
        rows = recovered.records(
            source="shared-index-runner", instrument=record.instrument.value, timeframe="tick"
        )
        assert len(rows) == 2
    finally:
        recovered.close()


def test_atomic_callback_identity_rolls_back_when_observation_insert_fails(tmp_path):
    from app.backtesting.historical_catalog import HistoricalRecord
    from app.market_data.daily_shard_catalog import shard_path, _record_date

    path = tmp_path / "callback-identity-rollback.sqlite3"
    timestamp_ns = time_ns()
    record = _record("708", timestamp_ns)
    event = HistoricalRecord(
        source="shared-index-runner", instrument=record.instrument.value,
        timeframe="tick", timestamp_ns=timestamp_ns, sequence=1,
        payload=record.as_dict(),
    )
    catalog = DailyMarketDataShardCatalog(path)
    shard = catalog._open(shard_path(path, _record_date(timestamp_ns)))
    shard._db.execute("""
        CREATE TRIGGER fail_observation_insert
        BEFORE INSERT ON data_catalog
        WHEN NEW.source = 'shared-index-runner'
        BEGIN SELECT RAISE(ABORT, 'simulated journal insert failure'); END
    """)
    shard._db.commit()
    try:
        try:
            catalog.ingest_observation_if_identity_absent(
                event, receive_identity_ns=timestamp_ns + 50, ingested_at_ns=timestamp_ns + 60
            )
        except Exception as exc:
            assert "simulated journal insert failure" in str(exc)
        else:
            raise AssertionError("expected injected observation insert failure")

        # The identity insert must have rolled back with the failed observation.
        shard._db.execute("DROP TRIGGER fail_observation_insert")
        shard._db.commit()
        assert catalog.ingest_observation_if_identity_absent(
            event, receive_identity_ns=timestamp_ns + 50, ingested_at_ns=timestamp_ns + 70
        ) is True
    finally:
        catalog.close()


def test_queued_writer_failure_retains_batch_and_prevents_clean_journal_close(tmp_path, monkeypatch):
    path = tmp_path / "failed-queued-write.sqlite3"
    journal = SharedIndexObservationJournal(
        str(path), queue_capacity=4, batch_size=1, flush_seconds=0.02,
    )
    write_failed = Event()
    close_called = Event()

    def fail_write(records, *, ingested_at_ns=0):
        write_failed.set()
        raise OSError("simulated SQLite disk write failure")

    monkeypatch.setattr(journal._serialized_repository, "write_batch", fail_write)
    monkeypatch.setattr(
        journal._serialized_repository, "close",
        lambda: close_called.set(),
    )
    record = _record("909", time_ns())
    journal.start()
    assert journal.submit(record) is True
    assert write_failed.wait(timeout=2.0)

    try:
        journal.ingestor._thread.join(timeout=2.0)
        assert not journal.ingestor._thread.is_alive()
        snapshot = journal.snapshot()["writer"]
        assert snapshot["writer_failed"] is True
        assert snapshot["failed_batch_size"] == 1
        assert "simulated SQLite disk write failure" in snapshot["failed_batch_error"]

        try:
            journal.submit(replace(record, ltp=126.0))
        except RuntimeError as exc:
            assert "writer is failed" in str(exc)
        else:
            raise AssertionError("failed writer must reject new queued observations")

        try:
            journal.close(timeout=2.0)
        except RuntimeError as exc:
            assert "not cleanly drained" in str(exc)
        else:
            raise AssertionError("failed batch must prevent clean journal shutdown")

        # A failed drain must not checkpoint/close the repository as though
        # all accepted observations had reached durable storage.
        assert close_called.is_set() is False
    finally:
        # This test intentionally leaves the repository open to assert fail-closed
        # behavior; close the underlying test database explicitly.
        journal.repository.close()


def test_arrival_replay_merges_delayed_events_across_daily_shards_and_restart(tmp_path):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    ist = ZoneInfo("Asia/Kolkata")
    day_one = int(datetime(2026, 11, 29, 10, 0, tzinfo=ist).timestamp()) * 1_000_000_000
    day_two = int(datetime(2026, 11, 30, 10, 0, tzinfo=ist).timestamp()) * 1_000_000_000
    path = tmp_path / "multi-day-arrivals.sqlite3"
    journal = SharedIndexObservationJournal(str(path))

    # Arrival order deliberately differs from source-time/day-shard order.
    newest_source_time = _record("909", day_two)
    delayed_old_day = replace(
        newest_source_time,
        timestamp_ns=day_one,
        provider_sequence_number=2,
        provider_session_id="multi-day-session",
        ltp=124.0,
    )
    first_arrival = replace(
        newest_source_time,
        provider_session_id="multi-day-session",
        provider_sequence_number=1,
    )
    assert journal.admit(first_arrival) is True
    assert journal.admit(delayed_old_day) is True

    first_page = journal.replay_arrivals_page(
        instrument=first_arrival.instrument.value, limit=1,
    )
    assert [event.timestamp_ns for event in first_page["events"]] == [day_two]
    assert first_page["next_cursor"] is not None
    second_page = journal.replay_arrivals_page(
        instrument=first_arrival.instrument.value,
        after_sequence=first_page["next_cursor"],
        limit=10,
    )
    assert [event.timestamp_ns for event in second_page["events"]] == [day_one]
    assert second_page["next_cursor"] > first_page["next_cursor"]
    journal.close()

    restarted = SharedIndexObservationJournal(str(path))
    after_restart = replace(
        newest_source_time,
        timestamp_ns=day_two + 1_000_000_000,
        provider_session_id="multi-day-session",
        provider_sequence_number=3,
        ltp=126.0,
    )
    assert restarted.admit(after_restart) is True
    resumed = restarted.replay_arrivals_page(
        instrument=first_arrival.instrument.value,
        after_sequence=second_page["next_cursor"],
        limit=10,
    )
    assert [event.timestamp_ns for event in resumed["events"]] == [after_restart.timestamp_ns]
    assert resumed["next_cursor"] > second_page["next_cursor"]
    # Both day shards are independently present; replay must merge, not choose one.
    assert len(restarted.repository.catalog.shard_paths()) == 2
    restarted.close()



def test_batch_profiling_callbacks_run_after_process_lock_is_released(tmp_path):
    path = tmp_path / "profile-lock-boundary.sqlite3"
    observed_phases = []

    def profile(phase, _milliseconds):
        # A separate file descriptor must be able to acquire the advisory lock
        # from inside every callback. If profiling runs inside the critical
        # section, LOCK_NB raises BlockingIOError and this regression fails.
        with (path.with_name(f"{path.stem}_arrival_sequence.lock")).open("a+b") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            observed_phases.append(phase)
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    coordinator = SQLiteArrivalSequenceCoordinator(path, profile_callback=profile)
    try:
        result = coordinator.run_serialized_batch(
            source="shared-index-runner",
            timeframe="tick",
            count=3,
            operation=lambda sequences: sequences,
        )

        assert result == (1, 2, 3)
        # The callback only appends after acquiring the separate advisory
        # lock. Missing phases therefore still fail if *any* callback was
        # swallowed by the observational profiler's exception boundary.
        assert observed_phases == [
            "lock_wait", "sequence_ledger", "event_operation", "lock_hold",
            "sequence_ledger_mutex_wait", "sequence_ledger_begin",
            "sequence_ledger_statement", "sequence_ledger_commit",
        ]
        assert coordinator.latest_reserved_sequence(source="shared-index-runner", timeframe="tick") == 3
    finally:
        coordinator.close()


def test_live_journal_enforces_full_wal_durability_and_avoids_idle_legacy_writer(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "full-durability.sqlite3"))
    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "INDICES", "999"),
        symbol="NIFTY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=1_780_000_000_000_000_000,
        ltp=25000.0,
    )
    journal.start()
    assert journal.admit(record) is True

    shard = next(iter(journal.repository.catalog._catalogs.values()))
    assert str(shard._db.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"
    assert shard._db.execute("PRAGMA synchronous").fetchone()[0] == 2
    snapshot = journal.snapshot()
    assert snapshot["admission"]["durability"] == {
        "journal_mode": "WAL",
        "synchronous": "FULL",
        "sequence_synchronous": "FULL",
        "acknowledgement": "after_identity_event_commit",
    }
    assert snapshot["writer"]["running"] is False
    assert snapshot["admission"]["writer_running"] is True
    journal.close(timeout=5.0)
    assert journal._sequence_coordinator._connection is None


def test_journal_batch_transaction_rolls_back_all_identity_and_event_rows(tmp_path):
    import sqlite3

    from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord

    catalog = HistoricalCatalog(str(tmp_path / "atomic-batch.sqlite3"), synchronous="FULL")
    catalog._db.execute(
        """
        CREATE TRIGGER fail_second_batch_event
        BEFORE INSERT ON data_catalog
        WHEN NEW.instrument = 'NFO:DERIVATIVES:second'
        BEGIN SELECT RAISE(ABORT, 'simulated database or disk is full'); END
        """
    )
    records = (
        HistoricalRecord("shared-index-runner", "NFO:DERIVATIVES:first", "tick", 1_780_000_000_000_000_000, {"ltp": 1}, 1),
        HistoricalRecord("shared-index-runner", "NFO:DERIVATIVES:second", "tick", 1_780_000_000_000_000_001, {"ltp": 2}, 2),
    )
    observations = tuple(
        (record, 1_780_000_000_100_000_000 + index, None, None, 1_780_000_000_200_000_000)
        for index, record in enumerate(records)
    )
    try:
        try:
            catalog.ingest_observations_if_identity_absent_batch(observations)
        except sqlite3.IntegrityError as exc:
            assert "simulated database or disk is full" in str(exc)
        else:
            raise AssertionError("injected batch storage failure must abort the transaction")
        assert catalog.count(source="shared-index-runner", timeframe="tick") == 0
        assert catalog._db.execute(
            "SELECT COUNT(*) FROM callback_observation_identity"
        ).fetchone()[0] == 0
        assert catalog.watermark(
            source="shared-index-runner", instrument="NFO:DERIVATIVES:first", timeframe="tick"
        ) is None
    finally:
        catalog.close()


def test_arrival_sequence_allocator_reuses_two_isolated_full_sync_connections(tmp_path, monkeypatch):
    import app.market_data.arrival_sequence_coordinator as coordinator_module

    statements = []
    connections = []
    original_connect = coordinator_module.sqlite3.connect

    def traced_connect(*args, **kwargs):
        connection = original_connect(*args, **kwargs)
        connection.set_trace_callback(statements.append)
        connections.append(connection)
        return connection

    monkeypatch.setattr(coordinator_module.sqlite3, "connect", traced_connect)
    coordinator = SQLiteArrivalSequenceCoordinator(
        tmp_path / "sequence-full.sqlite3", synchronous="FULL",
    )
    try:
        coordinator.ensure_at_least(source="shared-index-runner", timeframe="tick", minimum=0)
        assert coordinator.run_serialized(
            source="shared-index-runner", timeframe="tick", operation=lambda sequence: sequence,
        ) == 1
        assert coordinator.run_serialized_batch(
            source="shared-index-runner", timeframe="tick", count=2,
            operation=lambda sequences: sequences,
        ) == (2, 3)
        assert coordinator.reserve_range(source="shared-index-receive-identity", timeframe="tick", count=2) == (1, 2)
        # The receive namespace must use a separate reusable connection,
        # not a new connection per reservation or a shared writer mutex.
        assert coordinator.reserve_range(source="shared-index-receive-identity", timeframe="tick", count=2) == (3, 4)
        assert coordinator.run_serialized_batch(
            source="shared-index-runner", timeframe="tick", count=2,
            operation=lambda sequences: sequences,
        ) == (4, 5)
        assert connections == [coordinator._connection, coordinator._receive_connection]
        assert statements.count("PRAGMA synchronous=FULL") == 2
        assert statements.count("BEGIN IMMEDIATE") == 6
        for connection in connections:
            assert connection.execute("PRAGMA synchronous").fetchone()[0] == 2
            assert connection.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert not connection.in_transaction
    finally:
        coordinator.close()
        coordinator.close()
    import sqlite3
    import pytest
    for connection in connections:
        with pytest.raises(sqlite3.ProgrammingError):
            connection.execute("SELECT 1")
    with pytest.raises(RuntimeError, match="closed"):
        coordinator.reserve_range(source="shared-index-runner", timeframe="tick", count=1)

    with pytest.raises(RuntimeError, match="closed"):
        coordinator.reserve_range(source="shared-index-receive-identity", timeframe="tick", count=1)

def test_reusable_ledger_burns_failed_event_sequence_and_rolls_back_ledger_failure(tmp_path):
    import sqlite3
    import pytest

    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "reusable-ledger.sqlite3")
    identity = {"source": "shared-index-runner", "timeframe": "tick"}
    try:
        def fail_event(sequences):
            assert sequences == (1, 2)
            raise RuntimeError("injected event commit failure")

        with pytest.raises(RuntimeError, match="injected event commit failure"):
            coordinator.run_serialized_batch(**identity, count=2, operation=fail_event)
        assert coordinator.latest_reserved_sequence(**identity) == 2

        with sqlite3.connect(coordinator.database_path) as db:
            db.execute("""CREATE TRIGGER reject_update BEFORE UPDATE ON arrival_sequence
                        BEGIN SELECT RAISE(ABORT, 'injected ledger failure'); END""")
        with pytest.raises(sqlite3.IntegrityError, match="injected ledger failure"):
            coordinator.reserve_range(**identity, count=3)
        assert not coordinator._connection.in_transaction
        assert coordinator.latest_reserved_sequence(**identity) == 2
        with sqlite3.connect(coordinator.database_path) as db:
            db.execute("DROP TRIGGER reject_update")
        assert coordinator.reserve_range(**identity, count=2) == (3, 4)
    finally:
        coordinator.close()

    reopened = SQLiteArrivalSequenceCoordinator(tmp_path / "reusable-ledger.sqlite3")
    try:
        assert reopened.reserve_range(**identity, count=2) == (5, 6)
    finally:
        reopened.close()


def test_reusable_ledger_rejects_inherited_process_ownership(tmp_path, monkeypatch):
    import app.market_data.arrival_sequence_coordinator as coordinator_module
    import pytest

    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "process-owned.sqlite3")
    try:
        owner = coordinator_module.getpid()
        with monkeypatch.context() as patch:
            patch.setattr(coordinator_module, "getpid", lambda: owner + 1)
            with pytest.raises(RuntimeError, match="belongs to another process"):
                coordinator.reserve_range(source="shared-index-runner", timeframe="tick", count=1)
            with pytest.raises(RuntimeError, match="belongs to another process"):
                coordinator.close()
        assert coordinator.reserve_range(source="shared-index-runner", timeframe="tick", count=1) == (1,)
    finally:
        coordinator.close()


def test_out_of_range_timestamp_is_rejected_without_poisoning_admission_worker(tmp_path):
    from dataclasses import replace

    journal = SharedIndexObservationJournal(str(tmp_path / "timestamp-validation.sqlite3"))
    valid = _record("valid", 1_780_000_000_000_000_000)
    invalid = replace(valid, timestamp_ns=10**30)
    try:
        try:
            journal.admit(invalid)
        except ValueError as exc:
            assert "supported journal date range" in str(exc)
        else:
            raise AssertionError("out-of-range timestamp must be rejected before enqueue")
        assert journal.admit(valid) is True
        assert journal.snapshot()["admission"]["writer_failed"] is False
    finally:
        journal.close(timeout=5.0)


def test_admission_batch_wait_rejects_non_finite_values(tmp_path):
    import pytest

    for invalid_wait in (float("nan"), float("inf"), -float("inf"), True):
        with pytest.raises(ValueError, match="finite non-negative"):
            SharedIndexObservationJournal(
                str(tmp_path / f"invalid-wait-{str(invalid_wait)}.sqlite3"),
                admission_batch_wait_seconds=invalid_wait,
            )

def test_synchronous_admission_recovers_durable_cursor_and_provider_identity_after_restart(tmp_path):
    path = tmp_path / "synchronous-admission-restart.sqlite3"
    original = replace(
        _record("919", time_ns()),
        provider_session_id="process:3:1:7",
        provider_sequence_number=41,
    )
    first = SharedIndexObservationJournal(str(path))
    assert first.admit(original) is True
    first_cursor = first.replay_arrivals_page(
        instrument=original.instrument.value, limit=10,
    )["next_cursor"]
    assert first_cursor is not None
    first.close(timeout=5.0)

    recovered = SharedIndexObservationJournal(str(path))
    try:
        replay = recovered.replay_arrivals_page(
            instrument=original.instrument.value, limit=10,
        )
        assert len(replay["events"]) == 1
        assert replay["events"][0].sequence == first_cursor
        assert replay["events"][0].payload["provider_sequence_number"] == 41

        # A provider retransmission after process restart remains a duplicate;
        # a new provider sequence gets a strictly later durable arrival cursor.
        assert recovered.admit(original) is False
        next_record = replace(
            original,
            timestamp_ns=original.timestamp_ns + 1_000_000,
            provider_sequence_number=42,
            ltp=126.0,
        )
        assert recovered.admit(next_record) is True
        resumed = recovered.replay_arrivals_page(
            instrument=original.instrument.value,
            after_sequence=first_cursor,
            limit=10,
        )
        assert [event.payload["provider_sequence_number"] for event in resumed["events"]] == [42]
        assert resumed["next_cursor"] > first_cursor
    finally:
        recovered.close(timeout=5.0)

def test_acknowledged_full_sync_admission_survives_abrupt_writer_process_exit(tmp_path):
    import subprocess
    import sys
    from pathlib import Path

    path = tmp_path / "abrupt-process-exit.sqlite3"
    script = r'''
import os
import sys
from time import time_ns
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal

journal = SharedIndexObservationJournal(sys.argv[1])
record = MarketDataRecord(
    instrument=InstrumentKey("NFO", "NFO", "991919"),
    symbol="NIFTY-CRASH-TEST",
    instrument_type=InstrumentType.OPTION,
    timestamp_ns=time_ns(),
    provider_session_id="crash-test:3:1:8",
    provider_sequence_number=91,
    ltp=125.0,
    oi=1000,
    volume=500,
    underlying="NIFTY",
    expiry="2026-12-03",
    strike=25000.0,
    option_type=OptionType.CALL,
    lot_size=65,
)
assert journal.admit(record) is True
# Simulate abrupt process death after the durable acknowledgement, without
# journal.close(), SQLite checkpoint, or Python object finalizers.
os._exit(0)
'''
    backend_root = Path(__file__).resolve().parents[2]
    completed = subprocess.run(
        [sys.executable, "-c", script, str(path)],
        cwd=backend_root,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert completed.returncode == 0, completed.stderr

    recovered = SharedIndexObservationJournal(str(path))
    try:
        replay = recovered.replay_arrivals_page(
            instrument="NFO:NFO:991919", limit=10,
        )
        assert len(replay["events"]) == 1
        event = replay["events"][0]
        assert event.payload["provider_sequence_number"] == 91
        assert event.payload["ltp"] == 125.0
        assert recovered.admit(
            replace(
                _record("991919", event.timestamp_ns),
                provider_session_id="crash-test:3:1:8",
                provider_sequence_number=91,
            )
        ) is False
    finally:
        recovered.close(timeout=5.0)



def test_callback_batch_updates_each_instrument_watermark_once(tmp_path):
    from app.backtesting.historical_catalog import HistoricalRecord
    from app.market_data.daily_shard_catalog import (
        DailyMarketDataShardCatalog, _record_date, shard_path,
    )

    path = tmp_path / "batched-watermark-updates.sqlite3"
    timestamp = time_ns()
    catalog = DailyMarketDataShardCatalog(str(path), synchronous="FULL")
    shard = catalog._open(shard_path(path, _record_date(timestamp)))
    shard._db.execute(
        "CREATE TABLE watermark_write_probe (id INTEGER PRIMARY KEY AUTOINCREMENT)"
    )
    shard._db.execute("""
        CREATE TRIGGER count_watermark_insert
        AFTER INSERT ON source_watermarks
        BEGIN INSERT INTO watermark_write_probe (id) VALUES (NULL); END
    """)
    shard._db.execute("""
        CREATE TRIGGER count_watermark_update
        AFTER UPDATE ON source_watermarks
        BEGIN INSERT INTO watermark_write_probe (id) VALUES (NULL); END
    """)
    shard._db.commit()

    records = (
        HistoricalRecord("shared-index-runner", "NFO:DERIVATIVES:one", "tick",
                         timestamp, {"ltp": 101.0}, 1),
        HistoricalRecord("shared-index-runner", "NFO:DERIVATIVES:one", "tick",
                         timestamp + 1, {"ltp": 102.0}, 2),
        HistoricalRecord("shared-index-runner", "NFO:DERIVATIVES:one", "tick",
                         timestamp + 2, {"ltp": 103.0}, 3),
        HistoricalRecord("shared-index-runner", "NFO:DERIVATIVES:two", "tick",
                         timestamp + 3, {"ltp": 201.0}, 4),
    )
    observations = tuple(
        (record, timestamp + 100 + index, None, None, timestamp + 200)
        for index, record in enumerate(records)
    )
    try:
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (
            True, True, True, True,
        )
        assert shard._db.execute(
            "SELECT COUNT(*) FROM watermark_write_probe"
        ).fetchone()[0] == 2
        assert catalog.watermark(
            source="shared-index-runner",
            instrument="NFO:DERIVATIVES:one",
            timeframe="tick",
        ) == timestamp + 2
        assert catalog.count(source="shared-index-runner", timeframe="tick") == 4
    finally:
        catalog.close()



def test_global_arrival_replay_merges_instruments_and_resumes_from_one_cursor(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "global-arrival-replay.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    base = time_ns()
    records = [
        _record("GLOBAL-A", base + 30),
        _record("GLOBAL-B", base + 10),
        _record("GLOBAL-A", base + 20),
        _record("GLOBAL-C", base + 40),
    ]
    try:
        # Source timestamps deliberately differ from callback arrival order.
        assert journal.admit(records[0]) is True
        assert journal.admit(records[1]) is True
        assert journal.admit(records[2]) is True
        assert journal.admit(records[3]) is True

        first = journal.replay_all_arrivals_page(limit=2)
        assert len(first["events"]) == 2
        first_sequences = [event.sequence for event in first["events"]]
        assert first_sequences == sorted(first_sequences)
        assert [event.instrument for event in first["events"]] == [
            records[0].instrument.value,
            records[1].instrument.value,
        ]
        assert first["next_cursor"] == first_sequences[-1]

        second = journal.replay_all_arrivals_page(
            after_sequence=first["next_cursor"], limit=10,
        )
        assert [event.instrument for event in second["events"]] == [
            records[2].instrument.value,
            records[3].instrument.value,
        ]
        assert [event.sequence for event in second["events"]] == [3, 4]
        assert second["next_cursor"] == 4
        assert set(journal.instruments()) == {
            record.instrument.value for record in records
        }
    finally:
        journal.close(timeout=5.0)


def test_global_arrival_replay_validates_cursor_and_page_size(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "global-replay-validation.sqlite3"))
    try:
        for kwargs in (
            {"after_sequence": -1},
            {"after_sequence": True},
            {"limit": 0},
            {"limit": 10001},
        ):
            try:
                journal.replay_all_arrivals_page(**kwargs)
            except ValueError:
                pass
            else:
                raise AssertionError(f"invalid replay arguments accepted: {kwargs}")
    finally:
        journal.close(timeout=5.0)



def test_consumer_checkpoint_persists_across_journal_restart_and_never_regresses(tmp_path):
    path = tmp_path / "consumer-checkpoint.sqlite3"
    journal = SharedIndexObservationJournal(str(path))
    try:
        assert journal.load_consumer_checkpoint("iv-skew-flip") == 0
        assert journal.save_consumer_checkpoint("iv-skew-flip", 17) == 17
        assert journal.load_consumer_checkpoint("iv-skew-flip") == 17
        # A stale worker attempting to save an older cursor cannot move the
        # durable checkpoint backwards.
        assert journal.save_consumer_checkpoint("iv-skew-flip", 12) == 17
        assert journal.load_consumer_checkpoint("iv-skew-flip") == 17
        assert journal.save_consumer_checkpoint("iv-skew-flip", 18) == 18
    finally:
        journal.close(timeout=5.0)

    recovered = SharedIndexObservationJournal(str(path))
    try:
        assert recovered.load_consumer_checkpoint("iv-skew-flip") == 18
        assert recovered.load_consumer_checkpoint("other-consumer") == 0
    finally:
        recovered.close(timeout=5.0)


def test_consumer_checkpoint_rejects_invalid_names_and_sequences(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "consumer-checkpoint-validation.sqlite3"))
    try:
        for name in ("", " " * 2, "x" * 129):
            try:
                journal.load_consumer_checkpoint(name)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid consumer name accepted")
        for sequence in (-1, True, 1.5, "4"):
            try:
                journal.save_consumer_checkpoint("consumer", sequence)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid checkpoint sequence accepted")
    finally:
        journal.close(timeout=5.0)

def test_admit_with_sequence_returns_exact_durable_global_arrival_cursor(tmp_path):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "admit-sequence.sqlite3"),
        admission_batch_wait_seconds=0.0,
    )
    first = _record("SEQ-A", time_ns())
    second = _record("SEQ-B", time_ns() + 1)
    try:
        accepted_first, first_sequence = journal.admit_with_sequence(first)
        accepted_second, second_sequence = journal.admit_with_sequence(second)
        assert accepted_first is True
        assert accepted_second is True
        assert isinstance(first_sequence, int) and first_sequence > 0
        assert second_sequence == first_sequence + 1

        # A provider retransmission is rejected and cannot be mistaken for a
        # newly delivered event, even though the allocator may reserve a slot.
        duplicate = replace(
            first,
            timestamp_ns=first.timestamp_ns + 1,
        )
        # Keep the same provider identity so the journal rejects it atomically.
        duplicate = replace(
            duplicate,
            provider_session_id="sequence-test:3:1:1",
            provider_sequence_number=7,
        )
        original = replace(
            first,
            provider_session_id="sequence-test:3:1:1",
            provider_sequence_number=7,
        )
        assert journal.admit(original) is True
        accepted_duplicate, duplicate_sequence = journal.admit_with_sequence(original)
        assert accepted_duplicate is False
        assert isinstance(duplicate_sequence, int)
        assert journal.replay_all_arrivals_page(limit=20)["events"][-1].sequence < duplicate_sequence
    finally:
        journal.close(timeout=5.0)

def test_sqlite_checkpoint_store_handles_parallel_consumers_without_regression(tmp_path):
    from threading import Barrier, Thread

    journal = SharedIndexObservationJournal(
        str(tmp_path / "parallel-checkpoint-contention.sqlite3"),
    )
    worker_count = 8
    writes_per_worker = 80
    barrier = Barrier(worker_count)
    errors = []
    results = {}

    def advance_consumer(worker_index):
        name = f"consumer-{worker_index}"
        try:
            barrier.wait(timeout=3.0)
            persisted = 0
            for sequence in range(1, writes_per_worker + 1):
                persisted = journal.save_consumer_checkpoint(name, sequence)
                if sequence % 7 == 0:
                    # A stale/retried checkpoint must never move the cursor back.
                    assert journal.save_consumer_checkpoint(name, sequence - 1) == sequence
            results[name] = persisted
        except Exception as exc:
            errors.append(exc)

    workers = [
        Thread(target=advance_consumer, args=(index,))
        for index in range(worker_count)
    ]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=15.0)

        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        assert results == {
            f"consumer-{index}": writes_per_worker
            for index in range(worker_count)
        }
        snapshot = journal.consumer_checkpoints_snapshot()
        assert snapshot["consumer_count"] == worker_count
        assert snapshot["highest_sequence"] == writes_per_worker
        checkpoint_metrics = snapshot["metrics"]
        assert checkpoint_metrics["saves"] >= worker_count * writes_per_worker
        assert checkpoint_metrics["errors"] == 0
        assert checkpoint_metrics["lock_wait_total_ns"] >= 0
        assert checkpoint_metrics["operation_total_ns"] > 0
        assert checkpoint_metrics["operation_max_ns"] > 0
        for name in results:
            assert journal.load_consumer_checkpoint(name) == writes_per_worker
    finally:
        journal.close(timeout=5.0)


def test_parallel_real_sqlite_admission_preserves_global_sequence_order(tmp_path):
    from threading import Barrier, Thread
    from time import monotonic

    journal = SharedIndexObservationJournal(
        str(tmp_path / "parallel-sqlite-admission.sqlite3"),
        queue_capacity=256,
        admission_batch_size=32,
        admission_batch_wait_seconds=0.002,
    )
    producer_count = 4
    records_per_producer = 50
    total = producer_count * records_per_producer
    base = time_ns()
    barrier = Barrier(producer_count)
    sequences = []
    sequence_lock = __import__("threading").Lock()
    errors = []

    def produce(producer_index):
        local_sequences = []
        try:
            barrier.wait(timeout=3.0)
            for item_index in range(records_per_producer):
                timestamp = base + producer_index * records_per_producer + item_index + 1
                accepted, sequence = journal.admit_with_sequence(
                    _record(str(800 + producer_index), timestamp)
                )
                assert accepted is True
                assert isinstance(sequence, int) and sequence > 0
                local_sequences.append(sequence)
            with sequence_lock:
                sequences.extend(local_sequences)
        except Exception as exc:
            errors.append(exc)

    workers = [
        Thread(target=produce, args=(index,))
        for index in range(producer_count)
    ]
    started = monotonic()
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=20.0)

        elapsed_seconds = monotonic() - started
        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        assert len(sequences) == total
        assert len(set(sequences)) == total
        assert sorted(sequences) == list(range(min(sequences), min(sequences) + total))

        replay = journal.replay_all_arrivals_page(limit=total + 1)
        replay_sequences = [record.sequence for record in replay["events"]]
        assert replay_sequences == sorted(sequences)
        assert len(replay_sequences) == total
        assert replay["next_cursor"] == max(sequences)
        assert elapsed_seconds > 0
        admission = journal.snapshot()["admission"]
        assert admission["records"] == total
        assert admission["inserted"] == total
        assert admission["writer_failed"] is False
        # Record the observed rate without imposing a machine-dependent CI gate.
        observed_admissions_per_second = total / elapsed_seconds
        assert observed_admissions_per_second > 0
    finally:
        journal.close(timeout=10.0)

def test_checkpoint_writes_serialize_across_independent_sqlite_connections(tmp_path):
    from threading import Barrier, Thread

    path = tmp_path / "multi-connection-checkpoints.sqlite3"
    connection_count = 4
    writes_per_connection = 40
    journals = [SharedIndexObservationJournal(str(path)) for _ in range(connection_count)]
    barrier = Barrier(connection_count)
    errors = []
    final_values = {}

    def write_from_connection(index):
        name = f"cross-connection-{index}"
        try:
            barrier.wait(timeout=3.0)
            for sequence in range(1, writes_per_connection + 1):
                journals[index].save_consumer_checkpoint(name, sequence)
            final_values[name] = journals[index].load_consumer_checkpoint(name)
        except Exception as exc:
            errors.append(exc)

    workers = [
        Thread(target=write_from_connection, args=(index,))
        for index in range(connection_count)
    ]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=15.0)

        assert all(not worker.is_alive() for worker in workers)
        assert errors == []
        assert final_values == {
            f"cross-connection-{index}": writes_per_connection
            for index in range(connection_count)
        }
        # Every connection must observe the same committed checkpoint values.
        for index, journal in enumerate(journals):
            assert journal.load_consumer_checkpoint(f"cross-connection-{index}") == writes_per_connection
            metrics = journal.consumer_checkpoints_snapshot()["metrics"]
            assert metrics["saves"] == writes_per_connection
            assert metrics["errors"] == 0
            assert metrics["operation_total_ns"] > 0
    finally:
        for journal in journals:
            journal.close(timeout=10.0)



class _FakeWalCursor:
    def __init__(self, mode="wal"):
        self.mode = mode

    def fetchone(self):
        return (self.mode,)


class _FakeWalConnection:
    def __init__(self, *, busy_attempts=0, mode="wal", error=None):
        import sqlite3

        self.busy_attempts = busy_attempts
        self.mode = mode
        self.error = error
        self.journal_mode_calls = 0
        self.statements = []

    def execute(self, statement):
        import sqlite3

        self.statements.append(statement)
        if statement == "PRAGMA busy_timeout=5000":
            return _FakeWalCursor()
        if statement == "PRAGMA journal_mode=WAL":
            self.journal_mode_calls += 1
            if self.error is not None:
                raise self.error
            if self.journal_mode_calls <= self.busy_attempts:
                raise sqlite3.OperationalError("database is locked")
            return _FakeWalCursor(self.mode)
        raise AssertionError(f"unexpected SQL statement: {statement}")


def test_enable_sqlite_wal_retries_transient_lock_then_succeeds():
    connection = _FakeWalConnection(busy_attempts=3)

    _enable_sqlite_wal(connection, timeout_seconds=0.5)

    assert connection.journal_mode_calls == 4
    assert connection.statements[0] == "PRAGMA busy_timeout=5000"


def test_enable_sqlite_wal_does_not_retry_non_lock_operational_error():
    import sqlite3

    connection = _FakeWalConnection(error=sqlite3.OperationalError("disk I/O error"))

    try:
        _enable_sqlite_wal(connection, timeout_seconds=0.5)
    except sqlite3.OperationalError as exc:
        assert "disk I/O error" in str(exc)
    else:
        raise AssertionError("non-lock SQLite errors must fail immediately")

    assert connection.journal_mode_calls == 1


def test_enable_sqlite_wal_zero_deadline_attempts_once_then_fails_closed():
    import sqlite3

    connection = _FakeWalConnection(busy_attempts=10)

    try:
        _enable_sqlite_wal(connection, timeout_seconds=0)
    except sqlite3.OperationalError as exc:
        assert "database is locked" in str(exc)
    else:
        raise AssertionError("zero retry budget must not hide a locked database")

    assert connection.journal_mode_calls == 1


def test_enable_sqlite_wal_rejects_database_that_refuses_wal_mode():
    connection = _FakeWalConnection(mode="delete")

    try:
        _enable_sqlite_wal(connection, timeout_seconds=0.1)
    except RuntimeError as exc:
        assert "refused WAL" in str(exc)
    else:
        raise AssertionError("non-WAL journal mode must fail closed")

    assert connection.journal_mode_calls == 1


def test_checkpoint_database_initialization_retries_concurrent_wal_lock(tmp_path):
    path = tmp_path / "concurrent-checkpoint-init.sqlite3"
    worker_count = 8
    barrier = Barrier(worker_count)
    errors = []

    def initialize(worker_id):
        journal = None
        try:
            barrier.wait(timeout=10)
            journal = SharedIndexObservationJournal(str(path))
            assert journal.load_consumer_checkpoint(f"concurrent-init-{worker_id}") == 0
            assert journal.save_consumer_checkpoint(f"concurrent-init-{worker_id}", worker_id + 1) == worker_id + 1
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
        finally:
            if journal is not None:
                journal.close()

    threads = [
        Thread(target=initialize, args=(worker_id,), daemon=True)
        for worker_id in range(worker_count)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert all(not thread.is_alive() for thread in threads), "checkpoint initializer thread did not finish"
    assert not errors, "; ".join(errors)

    verifier = SharedIndexObservationJournal(str(path))
    try:
        for worker_id in range(worker_count):
            assert verifier.load_consumer_checkpoint(f"concurrent-init-{worker_id}") == worker_id + 1
    finally:
        verifier.close()


def test_reserved_watermark_is_exposed_by_authoritative_journal(tmp_path):
    journal = SharedIndexObservationJournal(str(tmp_path / "reservation-hint.sqlite3"))
    try:
        before = journal.latest_reserved_sequence()
        accepted, sequence = journal.admit_with_sequence(_record("707", time_ns()))
        assert accepted
        assert sequence > before
        assert journal.latest_reserved_sequence() >= sequence
        page = journal.replay_all_arrivals_page(after_sequence=before, limit=10)
        assert [row.sequence for row in page["events"]] == [sequence]
    finally:
        journal.close(timeout=5.0)


def test_receive_identity_reservation_does_not_wait_for_ordered_commit(tmp_path):
    """A blocked shard write must not fence every raw spool append lane."""
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "receive-isolation.sqlite3"
    writer = SQLiteArrivalSequenceCoordinator(path)
    receiver = SQLiteArrivalSequenceCoordinator(path)
    identity = {"source": "shared-index-receive-identity", "timeframe": "tick"}
    arrival = {"source": "shared-index-runner", "timeframe": "tick"}
    receiver.ensure_at_least(**identity, minimum=1000)
    entered, release, next_entered = Event(), Event(), Event()

    def blocked_commit(sequences):
        entered.set()
        assert release.wait(10)
        return sequences

    def next_commit(sequences):
        next_entered.set()
        return sequences

    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(writer.run_serialized_batch, **arrival, count=3, operation=blocked_commit)
        try:
            assert entered.wait(3)
            second = pool.submit(receiver.run_serialized_batch, **arrival, count=2, operation=next_commit)
            ids = pool.submit(receiver.reserve_range, **identity, count=256)
            assert ids.result(timeout=3) == tuple(range(1001, 1257))
            assert not next_entered.is_set()
            assert receiver.latest_reserved_sequence(**identity) == 1256
        finally:
            release.set()
        assert first.result(timeout=3) == (1, 2, 3)
        assert second.result(timeout=3) == (4, 5)
    # Restart and migration cannot reuse IDs reserved before a crash.
    reopened = SQLiteArrivalSequenceCoordinator(path)
    reopened.ensure_at_least(**identity, minimum=900)
    assert reopened.reserve_range(**identity, count=2) == (1257, 1258)


def test_concurrent_receive_identity_allocators_share_existing_ledger(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "receive-concurrent.sqlite3"
    allocators = [SQLiteArrivalSequenceCoordinator(path) for _ in range(8)]
    identity = {"source": "shared-index-receive-identity", "timeframe": "tick"}
    with ThreadPoolExecutor(max_workers=8) as pool:
        blocks = list(pool.map(lambda allocator: allocator.reserve_range(**identity, count=256), allocators))
    assert sorted(value for block in blocks for value in block) == list(range(1, 2049))
    assert allocators[0].latest_reserved_sequence(**identity) == 2048


def test_repository_counters_do_not_wait_for_replay_lock():
    from app.market_data.shared_index_observation_journal import _SerializedJournalRepository
    from concurrent.futures import ThreadPoolExecutor

    class CounterRepository:
        def stats(self):
            return {"records_inserted": 52}

    repository = _SerializedJournalRepository(CounterRepository())
    with ThreadPoolExecutor(max_workers=1) as pool:
        with repository._lock:
            future = pool.submit(repository.stats)
            assert future.result(timeout=2) == {"records_inserted": 52}


def test_receive_identity_can_progress_on_same_coordinator_during_event_commit(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    coordinator = SQLiteArrivalSequenceCoordinator(tmp_path / "same-ledger.sqlite3")
    entered, release = Event(), Event()
    stream = {"source": "shared-index-runner", "timeframe": "tick"}
    identity = {"source": "shared-index-receive-identity", "timeframe": "tick"}

    def blocked_commit(sequences):
        entered.set()
        assert release.wait(10)
        return sequences

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            writer = pool.submit(coordinator.run_serialized_batch, **stream, count=2, operation=blocked_commit)
            try:
                assert entered.wait(3)
                receive = pool.submit(coordinator.reserve_range, **identity, count=256)
                assert receive.result(timeout=3) == tuple(range(1, 257))
            finally:
                release.set()
            assert writer.result(timeout=3) == (1, 2)
    finally:
        coordinator.close()

def test_idempotent_checkpoint_retry_skips_sql_write_and_preserves_timestamp(tmp_path):
    path = str(tmp_path / "idempotent-checkpoint.sqlite3")
    journal = SharedIndexObservationJournal(path)
    try:
        assert journal.save_consumer_checkpoint("consumer", 17) == 17
        db = journal._consumer_checkpoint_db
        before = db.execute(
            "SELECT sequence, updated_at_ns FROM shared_index_consumer_checkpoints "
            "WHERE consumer_name=?", ("consumer",),
        ).fetchone()
        changes = db.total_changes
        statements = []
        db.set_trace_callback(statements.append)
        for _ in range(10):
            assert journal.save_consumer_checkpoint("consumer", 17) == 17
            assert journal.save_consumer_checkpoint("consumer", 12) == 17
        assert db.total_changes == changes
        assert not any(s.lstrip().upper().startswith(("INSERT", "UPDATE", "BEGIN", "COMMIT"))
                       for s in statements)
        assert db.execute(
            "SELECT sequence, updated_at_ns FROM shared_index_consumer_checkpoints "
            "WHERE consumer_name=?", ("consumer",),
        ).fetchone() == before
        assert journal.save_consumer_checkpoint("consumer", 18) == 18
        metrics = journal.consumer_checkpoints_snapshot()["metrics"]
        assert metrics["saves"] == 22
        assert metrics["save_writes"] == 2
        assert metrics["save_noops"] == 20
        db.set_trace_callback(None)
    finally:
        journal.close(timeout=5.0)

    reopened = SharedIndexObservationJournal(path)
    try:
        assert reopened.load_consumer_checkpoint("consumer") == 18
    finally:
        reopened.close(timeout=5.0)


def test_idempotent_checkpoint_retry_reads_other_connection_commit(tmp_path):
    path = str(tmp_path / "cross-connection-checkpoint.sqlite3")
    first = SharedIndexObservationJournal(path)
    second = SharedIndexObservationJournal(path)
    try:
        assert first.save_consumer_checkpoint("consumer", 4) == 4
        assert second.save_consumer_checkpoint("consumer", 9) == 9
        changes = first._consumer_checkpoint_db.total_changes
        assert first.save_consumer_checkpoint("consumer", 4) == 9
        assert first.save_consumer_checkpoint("consumer", 9) == 9
        assert first._consumer_checkpoint_db.total_changes == changes
        assert first.save_consumer_checkpoint("consumer", 10) == 10
        assert second.load_consumer_checkpoint("consumer") == 10
    finally:
        second.close(timeout=5.0)
        first.close(timeout=5.0)



def test_spooled_commit_reuses_exact_day_routing_and_preserves_delayed_shard_order(tmp_path, monkeypatch):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    import app.market_data.shared_index_observation_journal as module

    ist = ZoneInfo("Asia/Kolkata")
    midnight = datetime(2026, 12, 12, tzinfo=ist)
    newer = int(midnight.timestamp()) * 1_000_000_000
    older = int((midnight - timedelta(seconds=1)).timestamp()) * 1_000_000_000
    base = tmp_path / "route-reuse.sqlite3"
    journal = SharedIndexObservationJournal(str(base), spool_path=str(base)+".spool",
                                           external_replay_enabled=True)
    real_date = module._record_date
    dates = []
    def traced_date(stamp):
        dates.append(stamp)
        return real_date(stamp)
    monkeypatch.setattr(module, "_record_date", traced_date)
    try:
        journal._claim_write_mode("spooled")
        stamps = [newer, older, newer, older]
        received = time_ns()
        requests = [{"record": _record(str(700+i), stamp),
                     "received_at_ns": received+i, "receive_identity_ns": received+i}
                    for i, stamp in enumerate(stamps)]
        assert journal._commit_admission_batch(requests) == (True, True, True, True)
        assert dates == [newer, older]
        events = journal.replay_all_arrivals_page()["events"]
        assert [event.timestamp_ns for event in events] == stamps
        manifest = journal.try_external_replay_manifest()
        assert manifest is not None
        assert len(manifest["shards"]) == 2
        assert manifest["committed_sequence"] == events[-1].sequence
    finally:
        journal.close()


def test_shutdown_checkpoints_and_closes_only_opened_shards(tmp_path, monkeypatch):
    from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog
    from app.backtesting.historical_catalog import HistoricalCatalog

    base = tmp_path / "shutdown-owned.sqlite3"
    catalog = DailyMarketDataShardCatalog(base, synchronous="FULL")
    owned = tmp_path / "shutdown-owned_2026_12_11.sqlite3"
    untouched = tmp_path / "shutdown-owned_2026_12_10.sqlite3"
    handle = catalog._open(owned)
    historical = HistoricalCatalog(str(untouched), synchronous="FULL")
    historical.close()
    before = untouched.stat().st_mtime_ns
    def forbidden():
        raise AssertionError("shutdown must not discover additional shards")
    monkeypatch.setattr(catalog, "_catalogs_for_read", forbidden)
    assert len(catalog.checkpoint(mode="PASSIVE", opened_only=True)) == 3
    assert catalog._opened_catalogs() == (handle,)
    catalog.close()
    catalog.close()
    assert not catalog._opened_catalogs()
    assert untouched.stat().st_mtime_ns == before


def test_journal_shutdown_does_not_discover_additional_shards(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(str(tmp_path/"shutdown-journal.sqlite3"))
    def forbidden():
        raise AssertionError("shutdown performed historical shard discovery")
    monkeypatch.setattr(journal.repository.catalog, "_catalogs_for_read", forbidden)
    journal.close()
    journal.close()


def test_journal_replay_reads_do_not_wait_for_writer_lock(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from time import monotonic, sleep

    path = str(tmp_path / "nonblocking-replay.sqlite3")
    journal = SharedIndexObservationJournal(path)
    try:
        record = _record("NIFTY", 1_800_000_000_000_000_000)
        assert journal.admit_with_sequence(record)[0] is True
        deadline = monotonic() + 3.0
        while len(journal.replay_arrivals_page(instrument=record.instrument.value, after_sequence=0)["events"]) < 1 and monotonic() < deadline:
            sleep(0.01)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with journal._serialized_repository._lock:
                future = pool.submit(journal._serialized_repository.read_all_arrivals, after_sequence=0, limit=10)
                rows = future.result(timeout=2.0)
                assert len(rows) == 1
    finally:
        journal.close()


def test_systemd_stop_timeout_covers_journal_close_budget():
    from pathlib import Path
    import re

    service_path = Path(__file__).resolve().parents[3] / "deploy" / "algo-trading.service"
    text = service_path.read_text(encoding="utf-8")
    match = re.search(r"^TimeoutStopSec=(\d+)\s*$", text, re.MULTILINE)
    assert match is not None
    assert int(match.group(1)) >= 120
