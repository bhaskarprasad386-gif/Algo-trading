"""Ready-backlog regressions; no relaxed latency, capacity or durability gate."""
from time import monotonic, monotonic_ns, sleep, time_ns

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_event_transport import (
    MarketDataEvent, _KeyedLaneQueue, OPTION_BACKLOG_AGE_NS,
    PRODUCTION_OPTIONS_CATCHUP_DEPTH,
)
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder


def _record(n, *, session="session-1", instrument_id="2020"):
    stamp = time_ns()
    return MarketDataRecord(
        instrument=InstrumentKey("NFO", "NFO", instrument_id),
        symbol="NIFTY", instrument_type=InstrumentType.OPTION,
        timestamp_ns=stamp, received_at_wall_ns=stamp,
        provider_session_id=session, provider_sequence_number=n,
        ltp=100. + n / 100, strike=25000., option_type=OptionType.CALL,
    )


def _event(n, *, enqueued, session="session-1", instrument_id="2020"):
    record = _record(n, session=session, instrument_id=instrument_id)
    return MarketDataEvent(
        lane="options", partition=0, instrument_key=record.instrument.value,
        event_id=str(n), provider_session_id=session,
        provider_sequence_number=n, feed_epoch=session, record=record,
        enqueued_at_ns=enqueued, owner_generation=1,
    )


def test_aged_key_drains_full_ready_prefix_below_global_burst_threshold():
    # The failed production workload peaked at 508 pending options (512
    # aggregate trigger), so an aged individual key never used catch-up.
    queue = _KeyedLaneQueue(6144, 12, 64, 8, catchup_batch_limit=16,
                            catchup_depth=512)
    aged = monotonic_ns() - 2 * OPTION_BACKLOG_AGE_NS
    for n in range(1, 18):
        queue.put_nowait(_event(n, enqueued=aged))
    assert queue.qsize() == 17
    claim = queue.get(timeout=0)
    assert tuple(event.provider_sequence_number for event in claim) == tuple(range(1, 17))
    queue.task_done(claim)
    tail = queue.get(timeout=0)
    assert tuple(event.provider_sequence_number for event in tail) == (17,)
    queue.task_done(tail)
    assert queue.empty()



def test_global_options_backlog_triggers_before_previous_512_event_threshold():
    # Reproduce the production shape: 256 aged events spread across 128 keys,
    # only two queued per key. Per-key batching alone cannot trigger, so the
    # global threshold must start bounded catch-up before the old 512 mark.
    assert PRODUCTION_OPTIONS_CATCHUP_DEPTH == 256
    queue = _KeyedLaneQueue(6144, 12, 64, 8, catchup_batch_limit=16,
                            catchup_depth=PRODUCTION_OPTIONS_CATCHUP_DEPTH)
    aged = monotonic_ns() - 2 * OPTION_BACKLOG_AGE_NS
    for key in range(128):
        for sequence in (1, 2):
            queue.put_nowait(_event(sequence, enqueued=aged,
                                    instrument_id=f"key-{key}"))
    assert queue.qsize() == 256
    claim = queue.get(timeout=0)
    assert isinstance(claim, tuple)
    assert len(claim) == 2
    assert claim[0].instrument_key == claim[1].instrument_key
    assert [item.provider_sequence_number for item in claim] == [1, 2]
    queue.task_done(claim)



def test_catchup_respects_fresh_events_and_provider_epoch_boundaries():
    queue = _KeyedLaneQueue(6144, 12, 64, 8, catchup_batch_limit=16,
                            catchup_depth=512)
    # Deliberately future scheduling timestamps to deterministically model
    # a fresh claim without depending on the speed of a CI runner.
    fresh = monotonic_ns() + 1_000_000_000
    for n in range(1, 17):
        queue.put_nowait(_event(n, enqueued=fresh))
    claim = queue.get(timeout=0)
    assert len(claim) == 8
    queue.task_done(claim)
    tail = queue.get(timeout=0)
    queue.task_done(tail)
    aged = monotonic_ns() - 2 * OPTION_BACKLOG_AGE_NS
    for n in range(1, 19):
        queue.put_nowait(_event(n, enqueued=aged,
                                session="old" if n <= 10 else "new"))
    claim = queue.get(timeout=0)
    assert len(claim) == 10
    assert all(event.provider_session_id == "old" for event in claim)
    queue.task_done(claim)
    tail = queue.get(timeout=0)
    assert len(tail) == 8 and all(event.provider_session_id == "new" for event in tail)
    queue.task_done(tail)


def _production_recorder(path, commit, **kwargs):
    return SharedIndexSpoolRecorder(
        str(path), commit, checkpoint_interval_seconds=.25,
        independent_checkpoint=True, append_batch_wait_seconds=0, **kwargs,
    )


def test_fsynced_ready_backlog_uses_one_bounded_sql_transaction(tmp_path):
    # Real spool fsyncs and SQLite FULL-sync identity+event commits.
    catalog = HistoricalCatalog(str(tmp_path / "history.sqlite3"), synchronous="FULL")
    transaction_sizes = []

    def commit(rows):
        observations = []
        for row in rows:
            record = row["record"]
            n = record.provider_sequence_number
            historical = HistoricalRecord("shared-index-runner", record.instrument.value,
                                          "tick", record.timestamp_ns, record.as_dict(), n)
            observations.append((historical, row["receive_identity_ns"],
                                 record.provider_session_id, n, row["received_at_ns"]))
        result = catalog.ingest_observations_if_identity_absent_batch(observations)
        transaction_sizes.append(len(rows))
        return result

    recorder = _production_recorder(tmp_path / "ready.spool", commit, exclusive_append=True)
    try:
        for start in range(1, 601, 64):
            records = tuple(_record(n) for n in range(start, min(601, start + 64)))
            assert len(recorder.append_records(records)) == len(records)
        assert transaction_sizes == []  # ACK never waited for SQL.
        # Model a descheduled materializer without relying on slow I/O:
        # 600 appends are durable; no completed slow I/O is in the window.
        with recorder._lock:
            recorder._last_storage_pressure_at = None
            assert recorder._durable_backlog_locked() == 600
            assert recorder._effective_commit_limit_locked() == 512
        recorder.start()
        deadline = monotonic() + 5
        while recorder.snapshot()["sqlite_committed"] != 600:
            assert monotonic() < deadline
            sleep(.005)
        assert transaction_sizes[0] == 512
        assert sum(transaction_sizes) == 600
        assert catalog._db.execute("SELECT sequence FROM data_catalog ORDER BY sequence").fetchall() == [
            (n,) for n in range(1, 601)]
        assert catalog._db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone() == (600,)
        assert recorder.snapshot()["commit_ready_backlog_expanded_batches"] >= 1
    finally:
        recorder.close()
        catalog.close()


def test_ready_backlog_respects_checkpoint_and_wal_maintenance_bounds(tmp_path):
    recorder = _production_recorder(tmp_path / "bounds.spool", lambda rows: (True,) * len(rows),
                                    wal_checkpoint=lambda: (0, 1, 1))
    try:
        with recorder._lock:
            recorder._metrics["spool_appended"] = 600
            recorder._checkpoint_dirty_frames = 511
            assert recorder._effective_commit_limit_locked() == 512
            recorder._checkpoint_dirty_frames = 800
            assert recorder._commit_limit_while_checkpoint_locked() == 223
            recorder._checkpoint_dirty_frames = 1023
            assert recorder._commit_limit_while_checkpoint_locked() == 0
            recorder._wal_dirty_frames = recorder.WAL_CHECKPOINT_THRESHOLD_FRAMES
            assert recorder._wal_checkpoint_due_at_locked() is None
            recorder._wal_dirty_frames = recorder.WAL_CHECKPOINT_MAX_DEFER_FRAMES
            assert recorder._wal_checkpoint_due_at_locked() is not None
            recorder._wal_dirty_frames = recorder.WAL_CHECKPOINT_THRESHOLD_FRAMES
            recorder._metrics["historical_materialization_count"] = 600
            assert recorder._wal_checkpoint_due_at_locked() is not None
    finally:
        recorder.close()


def test_collection_does_not_wait_if_append_raced_the_initial_read(tmp_path):
    recorder = _production_recorder(tmp_path / "race.spool", lambda rows: (True,) * len(rows),
                                    exclusive_append=True)
    try:
        recorder.append_records(tuple(_record(n) for n in range(1, 33)))
        frames = recorder._read_batch()
        recorder.append_records(tuple(_record(n) for n in range(33, 97)))
        recorder.append_records(tuple(_record(n) for n in range(97, 129)))
        appended = recorder.snapshot()["spool_appended"]
        # The count sampled after the first read already includes all
        # additional records. No next append is needed to reach the target.
        original_wait = recorder._wake.wait
        def fail_wait(*args, **kwargs):
            raise AssertionError("ready verified prefix waited for another append")
        recorder._wake.wait = fail_wait
        try:
            recorder._wait_for_durable_collection(frames, .012, 128, appended)
        finally:
            recorder._wake.wait = original_wait
        assert recorder.snapshot()["commit_collection_target_ready_count"] == 1
    finally:
        recorder.close()
