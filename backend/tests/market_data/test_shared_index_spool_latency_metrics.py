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

    def slow_reserve(**kwargs):
        time.sleep(0.05)
        return original_reserve(**kwargs)

    def fast_append(payloads):
        time.sleep(0.005)
        return original_append(payloads)

    monkeypatch.setattr(coordinator, "reserve_range", slow_reserve)
    monkeypatch.setattr(recorder.spool, "append_many", fast_append)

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
        assert recorder.append(record) >= 0
        metrics = recorder.snapshot()
        assert metrics["identity_reservation_count"] == 1
        assert metrics["identity_reservation_total_ns"] >= 40_000_000
        assert metrics["append_fsync_count"] == 1
        assert metrics["append_fsync_total_ns"] < metrics["identity_reservation_total_ns"]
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
