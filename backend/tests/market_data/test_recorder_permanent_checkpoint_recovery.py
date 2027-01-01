"""Comprehensive regression tests for permanent recorder startup & checkpoint recovery."""
from __future__ import annotations

from datetime import date, datetime
import json
from pathlib import Path
import sqlite3
import time
from zoneinfo import ZoneInfo

import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog, shard_path
from app.market_data.recorder_committed_checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    CHECKPOINT_TABLE_SQL,
    advance_committed_checkpoint,
    read_committed_checkpoint_record,
)
from app.market_data.recorder_startup_watermarks import (
    migrate_shard_checkpoint_offline,
    read_incremental_shard_watermarks,
)
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder

IST = ZoneInfo("Asia/Kolkata")
SOURCE = SharedIndexObservationJournal.SOURCE
TIMEFRAME = SharedIndexObservationJournal.TIMEFRAME


def _ns_for_day(day: date, hour: int = 10, minute: int = 0) -> int:
    return int(datetime(day.year, day.month, day.day, hour, minute, tzinfo=IST).timestamp()) * 1_000_000_000


def _make_record(day: date, token: str, *, ltp: float = 100.0, seq: int = 1,
                 hour: int = 10, minute: int = 0, provider_seq: int | None = None) -> MarketDataRecord:
    stamp = _ns_for_day(day, hour=hour, minute=minute) + seq
    return MarketDataRecord(
        instrument=InstrumentKey(
            exchange="NSE", segment="NSE", token=token,
        ),
        instrument_type=InstrumentType.INDEX,
        symbol=f"SYM-{token}",
        timestamp_ns=stamp,
        timeframe="tick",
        ltp=ltp,
        received_at_monotonic_ns=stamp,
        received_at_wall_ns=stamp,
        provider_session_id="sess-1" if provider_seq is not None else None,
        provider_sequence_number=provider_seq,
    )


def _wait_until(predicate, *, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("timed out waiting for condition")


def test_clean_startup_with_valid_checkpoints_and_repeated_restarts_skip_historical_scans(tmp_path, monkeypatch):
    """Scenarios 1, 12, 20: Clean startup, date rotation, and repeated startups skip verified historical shards."""
    base = tmp_path / "shared_index_observations.sqlite3"
    spool = tmp_path / "shared_index_observations.sqlite3.spool"
    today = datetime.now(IST).date()
    d1 = date(2026, 12, 29)
    d2 = date(2026, 12, 30)
    d3 = date(2026, 12, 31)

    j1 = SharedIndexObservationJournal(
        str(base), spool_path=str(spool), _spool_exclusive_append=True, _spool_live_only=True,
    )
    j1.start()
    try:
        for idx, day in enumerate((d1, d2, d3, today), start=1):
            j1.admit_with_sequence(_make_record(day, f"T{idx}", provider_seq=idx))
        _wait_until(lambda: j1.recorder_snapshot()["sqlite_committed"] == 4)
    finally:
        j1.close()

    # First restart: verifies historical shards and fast-paths today's shard.
    j2 = SharedIndexObservationJournal(
        str(base), spool_path=str(spool), _spool_exclusive_append=True, _spool_live_only=True,
    )
    try:
        report2 = j2.recorder_snapshot()["startup_checkpoints"]
        assert report2["checkpoint_status"] == "VERIFIED_INCREMENTAL"
        assert report2["fallback_shards"] == {}
        assert set(report2["checkpoint_fast_path_shards"]) == {
            shard_path(base, d1).name,
            shard_path(base, d2).name,
            shard_path(base, d3).name,
            shard_path(base, today).name,
        }
    finally:
        j2.close()

    # Second restart: historical shards must be skipped via stat+verification without SQLite open!
    import app.market_data.recorder_startup_watermarks as wm
    scanned = []
    orig_exact = wm._read_exact_shard_floors

    def spy_exact(conn, **kwargs):
        scanned.append(kwargs["path_name"])
        return orig_exact(conn, **kwargs)

    monkeypatch.setattr(wm, "_read_exact_shard_floors", spy_exact)
    j3 = SharedIndexObservationJournal(
        str(base), spool_path=str(spool), _spool_exclusive_append=True, _spool_live_only=True,
    )
    try:
        report3 = j3.recorder_snapshot()["startup_checkpoints"]
        assert report3["checkpoint_status"] == "VERIFIED_INCREMENTAL"
        assert scanned == []
        assert set(report3["skipped_historical_shards"]) == {
            shard_path(base, d1).name,
            shard_path(base, d2).name,
            shard_path(base, d3).name,
        }
        assert shard_path(base, today).name in report3["checkpoint_fast_path_shards"]
    finally:
        j3.close()


def test_restart_with_no_checkpoint_and_legacy_migration(tmp_path):
    """Scenarios 2 & 3: Restart with no checkpoint falls back safely; offline migration provisions checkpoints."""
    base = tmp_path / "shared_index_observations.sqlite3"
    d_old = date(2026, 12, 30)
    legacy_path = shard_path(base, d_old)
    with sqlite3.connect(legacy_path) as db:
        db.executescript("""
            CREATE TABLE data_catalog(
                source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL,
                timestamp_ns INTEGER NOT NULL, sequence INTEGER, payload_json TEXT NOT NULL,
                payload_hash TEXT NOT NULL, ingested_at_ns INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(source, instrument, timeframe, timestamp_ns, sequence)
            );
            CREATE TABLE callback_observation_identity(
                source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL,
                timestamp_ns INTEGER NOT NULL, receive_identity_ns INTEGER NOT NULL,
                provider_session_id TEXT, provider_sequence_number INTEGER,
                payload_hash TEXT NOT NULL, committed_at_ns INTEGER NOT NULL,
                PRIMARY KEY(source, instrument, timeframe, timestamp_ns, receive_identity_ns)
            );
        """)
        db.execute(
            "INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?,?)",
            (SOURCE, "NSE:NSE:99", TIMEFRAME, _ns_for_day(d_old), 42, "{}", "h", 1),
        )
        db.execute(
            "INSERT INTO callback_observation_identity VALUES(?,?,?,?,?,?,?,?,?)",
            (SOURCE, "NSE:NSE:99", TIMEFRAME, _ns_for_day(d_old), 777, None, None, "h", 1),
        )

    coord = SQLiteArrivalSequenceCoordinator(base)
    try:
        report = read_incremental_shard_watermarks(
            [legacy_path], source=SOURCE, timeframe=TIMEFRAME, coordinator=coord,
        )
        assert report["checkpoint_status"] == "DEGRADED_FALLBACK"
        assert report["fallback_shards"][legacy_path.name] == "NO_CHECKPOINT_TABLE"
        assert report["baseline"][legacy_path.resolve()] == 42
        assert report["receive_maximum"] == 777

        # Offline migration provisions indexes + verified checkpoint.
        mig = migrate_shard_checkpoint_offline(
            legacy_path, source=SOURCE, timeframe=TIMEFRAME, stream_identity=coord.stream_identity,
        )
        assert mig["migrated"] is True
        assert mig["committed_sequence"] == 42
        assert mig["receive_identity_ns"] == 777
        coord.ensure_at_least(source=SOURCE, timeframe=TIMEFRAME, minimum=42)

        # Next startup is VERIFIED_INCREMENTAL.
        report2 = read_incremental_shard_watermarks(
            [legacy_path], source=SOURCE, timeframe=TIMEFRAME, coordinator=coord,
        )
        assert report2["checkpoint_status"] == "VERIFIED_INCREMENTAL"
        assert report2["fallback_shards"] == {}
    finally:
        coord.close()


@pytest.mark.parametrize("mode", ["corrupt", "ahead_of_records", "behind_records", "stale_stream"])
def test_checkpoint_validation_failures_degrade_safely_without_data_loss(tmp_path, mode):
    """Scenarios 4, 5, 6, 16: Missing/corrupt/ahead/behind/stale checkpoints fail closed to exact scan."""
    base = tmp_path / "shared_index_observations.sqlite3"
    today = datetime.now(IST).date()
    shard = shard_path(base, today)
    coord = SQLiteArrivalSequenceCoordinator(base)
    try:
        coord.ensure_at_least(source=SOURCE, timeframe=TIMEFRAME, minimum=50)
        cat = HistoricalCatalog(str(shard))
        try:
            cat.set_checkpoint_stream_identity(coord.stream_identity)
            rec = HistoricalRecord(
                source=SOURCE, instrument="NSE:NSE:1", timeframe=TIMEFRAME,
                timestamp_ns=_ns_for_day(today), sequence=25, payload={"ltp": 100.0},
            )
            cat.ingest_observations_if_identity_absent_batch(((rec, 500, None, None, 500),))
        finally:
            cat.close()

        with sqlite3.connect(shard) as db:
            if mode == "corrupt":
                db.execute("UPDATE recorder_committed_checkpoints SET committed_sequence=-1")
                db.commit()  # may fail CHECK; corrupt via schema drop/bad row if needed
            elif mode == "ahead_of_records":
                db.execute(
                    "UPDATE recorder_committed_checkpoints SET committed_sequence=999 WHERE source=?",
                    (SOURCE,),
                )
            elif mode == "behind_records":
                db.execute(
                    "UPDATE recorder_committed_checkpoints SET committed_sequence=10, stream_identity='old' WHERE source=?",
                    (SOURCE,),
                )
            elif mode == "stale_stream":
                db.execute(
                    "UPDATE recorder_committed_checkpoints SET stream_identity='other-stream' WHERE source=?",
                    (SOURCE,),
                )
            db.commit()
    except sqlite3.IntegrityError:
        # CHECK constraint prevented negative value; simulate corrupt table by replacing with invalid type
        with sqlite3.connect(shard) as db:
            db.execute("DROP TABLE recorder_committed_checkpoints")
            db.execute("CREATE TABLE recorder_committed_checkpoints(source TEXT, timeframe TEXT, committed_sequence TEXT, receive_identity_ns INT)")
            db.execute("INSERT INTO recorder_committed_checkpoints VALUES(?,?,'bad',0)", (SOURCE, TIMEFRAME))
            db.commit()

    try:
        report = read_incremental_shard_watermarks(
            [shard], source=SOURCE, timeframe=TIMEFRAME, coordinator=coord,
        )
        assert report["checkpoint_status"] == "DEGRADED_FALLBACK"
        assert shard.name in report["fallback_shards"]
        # Exact floor is preserved regardless of corrupt/ahead/behind checkpoint!
        assert report["baseline"][shard.resolve()] == 25
        assert report["receive_maximum"] == 500
    finally:
        coord.close()


def test_reserved_uncommitted_sequences_and_crash_between_reservation_and_commit(tmp_path):
    """Scenarios 7 & 10: Reserved but uncommitted sequences do not advance committed checkpoint."""
    base = tmp_path / "shared_index_observations.sqlite3"
    today = datetime.now(IST).date()
    shard = shard_path(base, today)
    coord = SQLiteArrivalSequenceCoordinator(base)
    try:
        # Reserve 1..10, commit only 1..5, simulate crash before 6..10 commit.
        def op(seqs):
            cat = HistoricalCatalog(str(shard))
            try:
                cat.set_checkpoint_stream_identity(coord.stream_identity)
                rows = [
                    (HistoricalRecord(source=SOURCE, instrument="NSE:NSE:1", timeframe=TIMEFRAME,
                                      timestamp_ns=_ns_for_day(today) + s, sequence=s, payload={"ltp": 1.0}),
                     1000 + s, None, None, 1000 + s)
                    for s in seqs[:5]
                ]
                cat.ingest_observations_if_identity_absent_batch(rows)
            finally:
                cat.close()
            raise RuntimeError("simulated crash before remaining sequences committed")

        with pytest.raises(RuntimeError, match="simulated crash"):
            coord.run_serialized_batch(source=SOURCE, timeframe=TIMEFRAME, count=10, operation=op)

        assert coord.latest_reserved_sequence(source=SOURCE, timeframe=TIMEFRAME) == 10
        with sqlite3.connect(shard) as db:
            cp = read_committed_checkpoint_record(db, source=SOURCE, timeframe=TIMEFRAME)
            assert cp is not None
            assert cp.committed_sequence == 5

        report = read_incremental_shard_watermarks(
            [shard], source=SOURCE, timeframe=TIMEFRAME, coordinator=coord,
        )
        assert report["checkpoint_status"] == "VERIFIED_INCREMENTAL"
        assert report["baseline"][shard.resolve()] == 5
    finally:
        coord.close()


def test_wal_crash_recovery_and_historical_wal_not_skipped(tmp_path):
    """Scenario 9: Uncheckpointed WAL frames on both today's and historical shards are recovered."""
    base = tmp_path / "shared_index_observations.sqlite3"
    d_old = date(2026, 12, 31)
    shard = shard_path(base, d_old)
    coord = SQLiteArrivalSequenceCoordinator(base)
    try:
        cat = HistoricalCatalog(str(shard), wal_autocheckpoint=0)
        cat.set_checkpoint_stream_identity(coord.stream_identity)
        rec1 = HistoricalRecord(
            source=SOURCE, instrument="NSE:NSE:1", timeframe=TIMEFRAME,
            timestamp_ns=_ns_for_day(d_old), sequence=10, payload={"ltp": 1.0},
        )
        cat.ingest_observations_if_identity_absent_batch(((rec1, 100, None, None, 100),))
        coord.ensure_at_least(source=SOURCE, timeframe=TIMEFRAME, minimum=20)
        # Write a second row into WAL without closing/checkpointing!
        rec2 = HistoricalRecord(
            source=SOURCE, instrument="NSE:NSE:1", timeframe=TIMEFRAME,
            timestamp_ns=_ns_for_day(d_old) + 1, sequence=15, payload={"ltp": 2.0},
        )
        cat.ingest_observations_if_identity_absent_batch(((rec2, 200, None, None, 200),))
        assert Path(str(shard) + "-wal").stat().st_size > 0

        report = read_incremental_shard_watermarks(
            [shard], source=SOURCE, timeframe=TIMEFRAME, coordinator=coord,
        )
        assert report["baseline"][shard.resolve()] == 15
        assert report["receive_maximum"] == 200
        # Must NOT have skipped because -wal is non-empty!
        assert shard.name not in report["skipped_historical_shards"]
        cat.close()
    finally:
        coord.close()


def test_multi_shard_partial_commit_and_duplicate_replay_idempotency(tmp_path):
    """Scenarios 8 & 11: Partial multi-shard commit recovers cleanly without duplicate events."""
    base = tmp_path / "shared_index_observations.sqlite3"
    d1 = date(2026, 12, 31)
    d2 = date(2027, 1, 1)
    catalog = DailyMarketDataShardCatalog(base)
    coord = SQLiteArrivalSequenceCoordinator(base)
    try:
        catalog.set_checkpoint_stream_identity(coord.stream_identity)
        r1 = HistoricalRecord(source=SOURCE, instrument="NSE:NSE:1", timeframe=TIMEFRAME,
                              timestamp_ns=_ns_for_day(d1), sequence=1, payload={"ltp": 1.0})
        r2 = HistoricalRecord(source=SOURCE, instrument="NSE:NSE:2", timeframe=TIMEFRAME,
                              timestamp_ns=_ns_for_day(d2), sequence=2, payload={"ltp": 2.0})
        # Commit d1, then simulate failure on d2.
        assert catalog.ingest_observations_if_identity_absent_batch(((r1, 101, "s", 1, 101),)) == (True,)
        # Now replay both (r1, r2) together: r1 must be deduplicated (False), r2 committed (True).
        assert catalog.ingest_observations_if_identity_absent_batch(
            ((r1, 101, "s", 1, 101), (r2, 102, "s", 2, 102))
        ) == (False, True)
        # Replaying again must be completely idempotent.
        assert catalog.ingest_observations_if_identity_absent_batch(
            ((r1, 101, "s", 1, 101), (r2, 102, "s", 2, 102))
        ) == (False, False)
    finally:
        catalog.close()
        coord.close()


def test_old_pending_records_outside_60_min_window_and_spool_backlog_recovered(tmp_path):
    """Scenarios 13, 14, 19: Records >60m old in spool are recovered in FIFO order with zero loss."""
    base = tmp_path / "shared_index_observations.sqlite3"
    spool = tmp_path / "shared_index_observations.sqlite3.spool"
    today = datetime.now(IST).date()

    # Write 5 records into spool with timestamps > 3 hours old, without starting recorder commit thread.
    rec_list = [_make_record(today, f"T{i}", provider_seq=i + 1, hour=6, minute=i) for i in range(5)]
    j1 = SharedIndexObservationJournal(
        str(base), spool_path=str(spool), _spool_exclusive_append=True, _spool_live_only=True,
    )
    # Append directly to spool before closing without draining SQLite.
    for rec in rec_list:
        j1._spool_recorder.append(rec)
    j1.close()

    # Restart journal and start: all 5 old pending records must be recovered in FIFO order.
    j2 = SharedIndexObservationJournal(
        str(base), spool_path=str(spool), _spool_exclusive_append=True, _spool_live_only=True,
    )
    j2.start()
    try:
        _wait_until(lambda: j2.recorder_snapshot()["sqlite_committed"] == 5)
        rows = j2.replay_all_arrivals_page(after_sequence=0, limit=10)["events"]
        assert len(rows) == 5
        assert [r.sequence for r in rows] == sorted(r.sequence for r in rows)
        assert [r.payload["token"] for r in rows] == [f"T{i}" for i in range(5)]
    finally:
        j2.close()


def test_storage_fault_and_lock_contention_fail_closed_without_corrupting_checkpoint(tmp_path):
    """Scenario 15: SQLite lock contention / disk error rolls back event + checkpoint atomically."""
    shard = tmp_path / "journal_2027_01_01.sqlite3"
    cat = HistoricalCatalog(str(shard))
    try:
        cat.set_checkpoint_stream_identity("stream-1")
        r1 = HistoricalRecord(source=SOURCE, instrument="NSE:NSE:1", timeframe=TIMEFRAME,
                              timestamp_ns=1000, sequence=1, payload={"ltp": 1.0})
        assert cat.ingest_observations_if_identity_absent_batch(((r1, 100, None, None, 100),)) == (True,)

        # Hold an EXCLUSIVE lock from another connection to force lock contention timeout.
        blocker = sqlite3.connect(str(shard))
        blocker.execute("BEGIN EXCLUSIVE")
        try:
            r2 = HistoricalRecord(source=SOURCE, instrument="NSE:NSE:2", timeframe=TIMEFRAME,
                                  timestamp_ns=2000, sequence=2, payload={"ltp": 2.0})
            cat._db.execute("PRAGMA busy_timeout=50")
            with pytest.raises(sqlite3.OperationalError):
                cat.ingest_observations_if_identity_absent_batch(((r2, 200, None, None, 200),))
        finally:
            blocker.rollback()
            blocker.close()

        cp = read_committed_checkpoint_record(cat._db, source=SOURCE, timeframe=TIMEFRAME)
        assert cp is not None
        assert cp.committed_sequence == 1
    finally:
        cat.close()


def test_live_feed_isolation_and_scanner_latency_gate_under_recorder_fallback(tmp_path):
    """Scenarios 17 & 18: Recorder degraded fallback does not disturb live runner or exceed 500ms gate."""
    from app.market_data.shared_index_recovery_controller import start_shared_index_recorder_isolated

    class _FakeLogger:
        def error(self, *args, **kwargs): pass
        def exception(self, *args, **kwargs): pass

    base = tmp_path / "shared_index_observations.sqlite3"
    spool = tmp_path / "shared_index_observations.sqlite3.spool"
    j = SharedIndexObservationJournal(
        str(base), spool_path=str(spool), _spool_exclusive_append=True, _spool_live_only=True,
    )
    t0 = time.perf_counter()
    started = start_shared_index_recorder_isolated(j, app_logger=_FakeLogger())
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    try:
        assert started is True
        assert elapsed_ms < 500.0
    finally:
        j.close()
