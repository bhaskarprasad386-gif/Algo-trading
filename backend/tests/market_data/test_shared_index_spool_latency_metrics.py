import time

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal


def test_identity_reservation_latency_is_not_counted_as_spool_fsync(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "latency-metrics.sqlite3"),
        spool_path=str(tmp_path / "latency-metrics.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    coordinator = recorder._identity_coordinator
    assert coordinator is not None

    original_reserve = coordinator.reserve_range
    original_append = recorder.spool.append_many

    # Drive the metric clock explicitly while still performing the real
    # reservation and durable append. Real fsync scheduling can make a
    # nominally 5ms phase slower than a nominally 50ms phase in CI.
    import app.market_data.shared_index_spool_recorder as module
    virtual_ns = [time.monotonic_ns()]

    def slow_reserve(**kwargs):
        result = original_reserve(**kwargs)
        virtual_ns[0] += 50_000_000
        return result

    def fast_append(payloads):
        result = original_append(payloads)
        virtual_ns[0] += 5_000_000
        return result

    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "LATENCY-METRICS"),
        symbol="LATENCY-METRICS",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=time.time_ns(),
        ltp=25000.0,
        underlying="NIFTY",
        received_at_wall_ns=time.time_ns(),
    )
    try:
        with monkeypatch.context() as clock:
            clock.setattr(module, "monotonic_ns", lambda: virtual_ns[0])
            clock.setattr(recorder, "_append_batch_wait_seconds", 0.)
            clock.setattr(coordinator, "reserve_range", slow_reserve)
            clock.setattr(recorder.spool, "append_many", fast_append)
            assert recorder.append(record) >= 0
            metrics = recorder.snapshot()
        assert metrics["identity_reservation_count"] == 1
        assert metrics["identity_reservation_total_ns"] == 50_000_000
        assert metrics["append_fsync_count"] == 1
        assert metrics["append_fsync_total_ns"] == 5_000_000
    finally:
        journal.close(timeout=3.0)


def test_record_serialization_and_end_to_end_ack_are_measured_separately(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "caller-latency.sqlite3"),
        spool_path=str(tmp_path / "caller-latency.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None

    original_as_dict = MarketDataRecord.as_dict
    original_append = recorder.spool.append_many

    def slow_serialize(record):
        time.sleep(0.03)
        return original_as_dict(record)

    def slow_durable_append(payloads):
        time.sleep(0.02)
        return original_append(payloads)

    monkeypatch.setattr(MarketDataRecord, "as_dict", slow_serialize)
    monkeypatch.setattr(recorder.spool, "append_many", slow_durable_append)

    record = MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", "CALLER-LATENCY"),
        symbol="CALLER-LATENCY",
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=time.time_ns(),
        ltp=25000.0,
        underlying="NIFTY",
        received_at_wall_ns=time.time_ns(),
    )
    try:
        assert recorder.append(record) >= 0
        metrics = recorder.snapshot()
        assert metrics["record_serialize_count"] == 1
        assert metrics["record_serialize_total_ns"] >= 20_000_000
        assert metrics["append_ack_count"] == 1
        assert metrics["append_ack_total_ns"] >= 15_000_000
        assert metrics["append_ack_total_ns"] > metrics["append_fsync_total_ns"]
    finally:
        journal.close(timeout=3.0)


def test_background_phase_cpu_and_wall_metrics_include_wait_without_counting_it_as_cpu(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "background.sqlite3"), spool_path=str(tmp_path / "background.spool"),
        spool_checkpoint_interval_seconds=0.0,
    )
    recorder = journal._spool_recorder
    original_commit = recorder._commit_batch

    def delayed_commit(requests):
        time.sleep(.06)
        return original_commit(requests)

    monkeypatch.setattr(recorder, "_commit_batch", delayed_commit)
    try:
        journal.start()
        assert journal.admit(MarketDataRecord(
            instrument=InstrumentKey("NSE", "NSE", "BACKGROUND-METRICS"),
            symbol="BACKGROUND-METRICS", instrument_type=InstrumentType.INDEX,
            timestamp_ns=time.time_ns(), ltp=25000., underlying="NIFTY",
        ))
        deadline = time.monotonic() + 5
        while recorder.snapshot()["sqlite_committed"] != 1 and time.monotonic() < deadline:
            time.sleep(.01)
        metrics = recorder.snapshot()
        assert metrics["sqlite_committed"] == 1
        assert metrics["sqlite_commit_total_ns"] >= 50_000_000
        assert metrics["sqlite_commit_total_ns"] - metrics["sqlite_commit_cpu_total_ns"] >= 40_000_000
        assert metrics["checkpoint_writes"] >= 1
        for phase in ("replay_read", "sqlite_commit", "checkpoint_sync"):
            assert 0 < metrics[f"{phase}_cpu_max_ns"] <= metrics[f"{phase}_cpu_total_ns"]
    finally:
        journal.close()
