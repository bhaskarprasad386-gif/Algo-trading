"""Exact, indexed restart watermarks; never infer from incomplete metadata."""
import random

from app.backtesting.historical_catalog import HistoricalCatalog
from app.market_data.daily_shard_catalog import DailyMarketDataShardCatalog


SOURCE = "shared-index-runner"
INDEX = "idx_data_catalog_source_instrument_timeframe_sequence"


def insert(db, rows):
    db.executemany("INSERT INTO data_catalog VALUES(?,?,?,?,?,?,?,?)", rows)
    db.commit()


def oracle(db, source=SOURCE, timeframe="tick"):
    return db.execute(
        "SELECT COALESCE(MAX(sequence), 0) FROM data_catalog WHERE source=? AND timeframe=?",
        (source, timeframe),
    ).fetchone()[0]


def test_exact_watermark_with_sparse_nonmonotonic_sequences_and_no_watermarks(tmp_path):
    rng = random.Random(10)
    path = str(tmp_path / "catalog.sqlite3")
    catalog = HistoricalCatalog(path)
    try:
        rows = [(rng.choice([SOURCE, "other"]), rng.choice(["", "A", "AA", "Z", "Ω"]),
                 rng.choice(["tick", "1m", "5m"]), i + 1,
                 rng.choice([None, i, 1000000 - i]), "{}", "", 0) for i in range(1000)]
        insert(catalog._db, rows)
        assert catalog._db.execute("SELECT COUNT(*) FROM source_watermarks").fetchone()[0] == 0
        for source in (SOURCE, "other", "missing"):
            for timeframe in ("tick", "1m", "5m", "missing"):
                assert catalog.max_sequence_for_stream(source=source, timeframe=timeframe) == oracle(
                    catalog._db, source, timeframe)
    finally:
        catalog.close()


def test_large_stream_uses_bounded_index_seeks_not_tick_scan():
    catalog = HistoricalCatalog()
    try:
        n = 100_000
        insert(catalog._db, ((SOURCE, f"I{i % 52:02d}", "tick", i + 1, n - i, "{}", "", 0)
                           for i in range(n)))
        # Count SQLite VM instructions in coarse, deterministic units rather
        # than assert wall-clock latency on a shared CI machine.
        steps = [0]
        def count():
            steps[0] += 1
            return 0
        catalog._db.set_progress_handler(count, 100)
        try:
            assert catalog.max_sequence_for_stream(source=SOURCE, timeframe="tick") == n
            indexed = steps[0]
            steps[0] = 0
            assert oracle(catalog._db) == n
            scanned = steps[0]
        finally:
            catalog._db.set_progress_handler(None, 0)
        assert scanned > 1000
        assert indexed * 20 < scanned
    finally:
        catalog.close()


def test_read_only_legacy_shard_without_sequence_index_retains_exact_floor(tmp_path):
    path = str(tmp_path / "journal_2026_12_29.sqlite3")
    catalog = HistoricalCatalog(path)
    insert(catalog._db, [(SOURCE, "A", "tick", 100, 900, "{}", "", 0)])
    catalog._db.execute(f"DROP INDEX {INDEX}")
    catalog._db.commit()
    catalog.close()
    catalog = HistoricalCatalog(path, read_only=True)
    try:
        assert catalog.max_sequence_for_stream(source=SOURCE, timeframe="tick") == 900
        assert not any(row[1] == INDEX for row in catalog._db.execute("PRAGMA index_list(data_catalog)"))
    finally:
        catalog.close()


def test_watermark_across_daily_shards_contains_legacy_highest_sequence(tmp_path):
    base = tmp_path / "journal.sqlite3"
    for day, maximum in (("29", 9999), ("30", 10), ("31", 200)):
        shard = HistoricalCatalog(str(tmp_path / f"journal_2026_12_{day}.sqlite3"))
        insert(shard._db, [(SOURCE, "A", "tick", 100, maximum, "{}", "", 0)])
        shard.close()
    catalog = DailyMarketDataShardCatalog(str(base))
    try:
        assert max(catalog.shard_sequence_watermarks(source=SOURCE, timeframe="tick").values()) == 9999
    finally:
        catalog.close()


def test_legacy_spool_seeds_all_identities_in_one_authenticated_pass(tmp_path, monkeypatch):
    import json
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
    from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder

    path = tmp_path / "journal.spool"
    # Highest identity is in the checkpointed prefix and uses the legacy key.
    payloads = [{"received_at_ns": 9_000_000}, {"receive_identity_ns": 125},
                {"receive_identity_ns": 450}, {"receive_identity_ns": 800}]
    spool = SharedIndexDurableSpool(path)
    spool.append_many(payloads)
    spool.close()
    end = path.stat().st_size
    with path.open("ab") as stream:
        stream.write(b'{"torn_tail":')
    (tmp_path / "journal.spool.checkpoint").write_text(json.dumps({"version": 1, "offset": end}))
    original = SharedIndexDurableSpool._decode_frame
    decoded = []
    def count(raw, **kwargs):
        decoded.append(1)
        return original(raw, **kwargs)
    monkeypatch.setattr(SharedIndexDurableSpool, "_decode_frame", staticmethod(count))
    coordinator = SQLiteArrivalSequenceCoordinator(str(tmp_path / "journal.sqlite3"))
    recorder = SharedIndexSpoolRecorder(str(path), lambda rows: tuple(True for _ in rows),
                                       identity_coordinator=coordinator, minimum_receive_identity_ns=50)
    try:
        assert len(decoded) == len(payloads)
        assert path.stat().st_size == end
        assert coordinator.latest_reserved_sequence(
            source="shared-index-receive-identity", timeframe="tick") == 9_000_000
        assert [value for _, value in recorder.spool.replay()] == payloads
    finally:
        recorder.close()
        coordinator.close()


def test_invalid_legacy_spool_identity_fails_closed_and_releases_lease(tmp_path):
    import pytest
    from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
    from app.market_data.shared_index_durable_spool import SharedIndexDurableSpool
    from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder, SpoolRecorderError

    path = tmp_path / "journal.spool"
    payloads = [{"receive_identity_ns": 900}, {"receive_identity_ns": True}]
    spool = SharedIndexDurableSpool(path)
    spool.append_many(payloads)
    spool.close()
    original = path.read_bytes()
    coordinator = SQLiteArrivalSequenceCoordinator(str(tmp_path / "journal.sqlite3"))
    try:
        with pytest.raises(SpoolRecorderError, match="invalid receive identity"):
            SharedIndexSpoolRecorder(str(path), lambda rows: tuple(True for _ in rows),
                                     identity_coordinator=coordinator)
        assert path.read_bytes() == original
        assert coordinator.latest_reserved_sequence(
            source="shared-index-receive-identity", timeframe="tick") == 0
        reopened = SharedIndexDurableSpool(path)
        try:
            assert [value for _, value in reopened.replay()] == payloads
        finally:
            reopened.close()
    finally:
        coordinator.close()
