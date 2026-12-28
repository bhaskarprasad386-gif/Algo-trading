from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_durable_spool import SpoolFullError
from app.market_data.shared_index_event_transport import SharedIndexEventTransport, TransportAdmission
from app.market_data.shared_index_market_data_runner import _pipeline_observability_snapshot
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder, SpoolBackpressureError


def _make_record(seq: int, *, token: str = "26000", symbol: str = "NIFTY",
                 kind: InstrumentType = InstrumentType.INDEX, ts_ns: int = 1_735_300_000_000_000_000) -> MarketDataRecord:
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "NFO", token),
        symbol=symbol,
        instrument_type=kind,
        ltp=24500.0 + seq * 0.05,
        timestamp_ns=ts_ns + seq * 1_000_000,
        provider_session_id="p1:3:1:1" if kind is not InstrumentType.INDEX else None,
        provider_sequence_number=seq if kind is not InstrumentType.INDEX else None,
        received_at_wall_ns=ts_ns + seq * 1_000_000,
        received_at_monotonic_ns=1_000_000 + seq * 1_000,
    )


@pytest.mark.parametrize("stall_ms", [50, 100, 250, 500, 1000])
def test_physical_storage_stall_preserves_durable_ack_and_degraded_health(tmp_path: Path, stall_ms: int):
    """Injected physical fsync stalls never ACK early, lose data, duplicate, or hide degradation."""
    committed: list[int] = []
    commit_lock = threading.Lock()

    def commit_batch(requests):
        with commit_lock:
            for req in requests:
                committed.append(req["receive_identity_ns"])
        return tuple(True for _ in requests)

    spool_path = tmp_path / f"stall_{stall_ms}.spool"
    recorder = SharedIndexSpoolRecorder(
        str(spool_path),
        commit_batch,
        batch_size=16,
        batch_wait_seconds=0.005,
        append_batch_wait_seconds=0.001,
        append_ack_timeout_seconds=5.0,
    )
    orig_append_many = recorder.spool.append_many
    stall_active = threading.Event()
    stall_active.set()
    ack_before_fsync = False

    def stalled_append_many(payloads):
        if stall_active.is_set():
            time.sleep(stall_ms / 1000.0)
        return orig_append_many(payloads)

    recorder.spool.append_many = stalled_append_many
    recorder.start()
    try:
        t0 = time.monotonic()
        recorder.append(_make_record(1))
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        if elapsed_ms < stall_ms * 0.85:
            ack_before_fsync = True
        assert not ack_before_fsync, "durable ACK returned before physical fsync completed"

        snap_during = recorder.snapshot()
        assert snap_during["append_fsync_max_ms"] >= stall_ms * 0.85
        assert snap_during["append_ack_p99_ms"] >= stall_ms * 0.85
        if stall_ms >= 5:
            assert snap_during["storage_degraded"] is True
            assert snap_during["storage_degradation_status"] == "DEGRADED_STORAGE_PRESSURE"

        stall_active.clear()
        for seq in range(2, 12):
            recorder.append(_make_record(seq))

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if len(committed) == 11:
                break
            time.sleep(0.01)

        assert len(committed) == 11
        assert len(set(committed)) == 11
        assert recorder.snapshot()["sqlite_duplicates"] == 0
    finally:
        recorder.close(timeout=5.0)


def test_spool_full_recovery_without_permanent_fencing(tmp_path: Path):
    """SpoolFullError rejects only unacknowledged writes and allows subsequent recovery."""
    committed: list[int] = []

    def commit_batch(requests):
        committed.extend(req["receive_identity_ns"] for req in requests)
        return tuple(True for _ in requests)

    recorder = SharedIndexSpoolRecorder(
        str(tmp_path / "full.spool"),
        commit_batch,
        max_spool_bytes=1024 * 1024,
        append_batch_wait_seconds=0.0,
    )
    orig_append_many = recorder.spool.append_many
    fail_once = {"flag": True}

    def injected_full(payloads):
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise SpoolFullError("simulated spool full")
        return orig_append_many(payloads)

    recorder.spool.append_many = injected_full
    recorder.start()
    try:
        with pytest.raises(SpoolBackpressureError):
            recorder.append(_make_record(1))
        assert recorder.snapshot()["spool_capacity_rejections"] >= 1
        assert recorder.snapshot()["failed"] is False

        recorder.append(_make_record(2))
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(committed) < 1:
            time.sleep(0.01)
        assert len(committed) == 1
    finally:
        recorder.close(timeout=5.0)


def _await_independent_wal_checkpoint(journal):
    recorder = journal._spool_recorder
    before = recorder.snapshot()["wal_checkpoint_count"]
    recorder._maybe_wal_checkpoint(force=True)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        snapshot = recorder.snapshot()
        if snapshot["wal_checkpoint_count"] > before and not snapshot["wal_checkpoint_inflight"]:
            assert snapshot["wal_checkpoint_execution"] == "INDEPENDENT_PASSIVE_CONNECTION"
            assert not snapshot["wal_checkpoint_error_count"]
            return
        time.sleep(0.005)
    pytest.fail("independent WAL checkpoint did not complete")


def test_isolated_wal_checkpoint_and_pipeline_observability_fields(tmp_path: Path):
    """Verify isolated WAL checkpointing, transport latency percentiles, and observability snapshot."""
    journal = SharedIndexObservationJournal(
        str(tmp_path / "journal.sqlite3"),
        spool_path=str(tmp_path / "journal.spool"),
        spool_batch_size=8,
        spool_batch_wait_seconds=0.005,
        spool_append_batch_wait_seconds=0.0,
    )
    transport = SharedIndexEventTransport(
        handler=lambda event: journal.admit(event.record),
        capacity_per_lane=128,
        partitions_per_lane=2,
    )
    journal.start()
    transport.start()
    try:
        for i in range(1, 21):
            rec = _make_record(i, token="99999", symbol="NIFTY26DEC", kind=InstrumentType.FUTURE)
            assert transport.enqueue_result(rec) is TransportAdmission.ACCEPTED
        assert transport.stop(timeout=5.0, drain=True)

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if journal.snapshot()["recorder"]["sqlite_committed"] >= 20:
                break
            time.sleep(0.01)

        _await_independent_wal_checkpoint(journal)
        j_snap = journal.snapshot()
        assert j_snap["recorder"]["sqlite_committed"] == 20
        t_snap = transport.snapshot()
        obs = _pipeline_observability_snapshot(
            {
                "accepted_ticks": 20,
                "durable_admitted_ticks": 20,
                "durable_admission_errors": 0,
                "durable_admission_rejected": 0,
                "observation_journal": j_snap,
            },
            t_snap,
            {"consumers": {}},
            journal=j_snap,
        )

        assert j_snap["recorder"]["wal_checkpoint_count"] >= 1
        assert "callback_to_admission_p50_ms" in obs["latency_ms"]
        assert "callback_to_admission_p95_ms" in obs["latency_ms"]
        assert "callback_to_admission_p99_ms" in obs["latency_ms"]
        assert "queue_wait_p99_ms" in obs["latency_ms"]
        assert "worker_dispatch_p99_ms" in obs["latency_ms"]
        assert "durable_ack_p99_ms" in obs["latency_ms"]
        assert "spool_fsync_p99_ms" in obs["latency_ms"]
        assert "spool_fsync_max_ms" in obs["latency_ms"]
        assert "sqlite_commit_p99_ms" in obs["latency_ms"]
        assert "sqlite_commit_max_ms" in obs["latency_ms"]
        assert "checkpoint_duration_ms" in obs["latency_ms"]
        assert "ipc_rtt_p99_ms" in obs["latency_ms"]
        assert "oldest_pending_observation_age_ms" in obs["latency_ms"]
        assert obs["storage"]["durable_observation_count"] >= 20
        assert obs["storage"]["storage_degradation_status"] in {"HEALTHY", "DEGRADED_STORAGE_PRESSURE"}
        assert "per_lane_queue_depth" in obs["transport"]
        assert "available" in obs["cpu_throttling"]
    finally:
        transport.stop(timeout=5.0, drain=True)
        journal.close(timeout=5.0)


def test_independent_wal_checkpoint_bounds_wal_and_never_starves_readers(tmp_path: Path):
    """Verify the owning writer uses FULL-sync WAL, independent maintenance and read-only readers."""
    from app.backtesting.historical_catalog import HistoricalCatalog

    journal = SharedIndexObservationJournal(
        str(tmp_path / "wal_bound.sqlite3"),
        spool_path=str(tmp_path / "wal_bound.spool"),
        spool_batch_size=32,
        spool_batch_wait_seconds=0.005,
        spool_append_batch_wait_seconds=0.0,
    )
    journal.start()
    try:
        assert journal.repository.catalog._wal_autocheckpoint == 0
        for i in range(1, 51):
            journal.admit(_make_record(i, token="88888", symbol="BANKNIFTY26DEC", kind=InstrumentType.FUTURE))

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if journal.snapshot()["recorder"]["sqlite_committed"] >= 50:
                break
            time.sleep(0.01)
        assert journal.snapshot()["recorder"]["sqlite_committed"] == 50

        writers = journal.repository.catalog._opened_catalogs()
        assert writers
        for writer in writers:
            assert writer._db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 0
            assert writer._db.execute("PRAGMA synchronous").fetchone()[0] == 2
            assert writer._db.execute("PRAGMA journal_size_limit").fetchone()[0] == 67108864
        shard_files = sorted(tmp_path.glob("wal_bound_*.sqlite3"))
        assert shard_files, "expected daily SQLite shard file"
        reader = HistoricalCatalog(str(shard_files[0]), read_only=True)
        try:
            count = reader._db.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0]
            assert count == 50
        finally:
            reader.close()

        _await_independent_wal_checkpoint(journal)
        wal_path = Path(f"{shard_files[0]}-wal")
        if wal_path.exists():
            assert wal_path.stat().st_size < 36 * 1024 * 1024
    finally:
        journal.close(timeout=5.0)

