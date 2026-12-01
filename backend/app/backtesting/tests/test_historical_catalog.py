import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord


def record(ts, price=100, sequence=None):
    return HistoricalRecord("vendor", "NIFTY", "1m", ts, {"price": price}, sequence)


def test_incremental_ingestion_deduplicates_and_updates_watermark():
    catalog = HistoricalCatalog()
    assert catalog.ingest([record(60), record(120)]) == 2
    assert catalog.ingest([record(60), record(120), record(180)]) == 1
    assert catalog.count() == 3
    assert catalog.watermark(source="vendor", instrument="NIFTY", timeframe="1m") == 180
    catalog.close()


def test_same_identity_with_changed_payload_is_rejected_atomically():
    catalog = HistoricalCatalog()
    catalog.ingest([record(60), record(120)])
    with pytest.raises(ValueError, match="conflicting historical record identity"):
        catalog.ingest([record(180), record(120, price=101), record(240)])
    assert catalog.count() == 2
    catalog.close()


def test_gap_detection_returns_repair_ranges():
    catalog = HistoricalCatalog()
    catalog.ingest([record(60), record(120), record(300), record(360)])
    assert catalog.gaps(source="vendor", instrument="NIFTY", timeframe="1m", interval_ns=60) == (
        # 180..240 are the missing cadence points between 120 and 300.
        catalog.gaps(source="vendor", instrument="NIFTY", timeframe="1m", interval_ns=60)[0],
    )
    gap = catalog.gaps(source="vendor", instrument="NIFTY", timeframe="1m", interval_ns=60)[0]
    assert (gap.start_ns, gap.end_ns) == (180, 240)
    catalog.close()


def test_gap_detection_rejects_non_positive_interval():
    catalog = HistoricalCatalog()
    with pytest.raises(ValueError, match="interval_ns must be positive"):
        catalog.gaps(source="vendor", instrument="NIFTY", timeframe="1m", interval_ns=0)
    with pytest.raises(ValueError, match="interval_ns must be positive"):
        catalog.gaps(source="vendor", instrument="NIFTY", timeframe="1m", interval_ns=-1)
    catalog.close()


def test_callback_identity_deduplicates_provider_sequence_within_session():
    catalog = HistoricalCatalog()
    first = HistoricalRecord(
        "shared-index-runner", "NSE:EQ:101", "tick", 100,
        {"price": 100}, sequence=1,
    )
    duplicate = HistoricalRecord(
        "shared-index-runner", "NSE:EQ:101", "tick", 100,
        {"price": 101}, sequence=2,
    )
    assert catalog.ingest_observation_if_identity_absent(
        first, receive_identity_ns=1001,
        provider_session_id="process-a:1:0:1",
        provider_sequence_number=77,
    ) is True
    # Provider sequence is authoritative even if a retransmission is
    # normalized with a different source timestamp.
    changed_timestamp_duplicate = HistoricalRecord(
        "shared-index-runner", "NSE:EQ:101", "tick", 101,
        {"price": 102}, sequence=3,
    )
    assert catalog.ingest_observation_if_identity_absent(
        changed_timestamp_duplicate, receive_identity_ns=1002,
        provider_session_id="process-a:1:0:1",
        provider_sequence_number=77,
    ) is False
    assert catalog.ingest_observation_if_identity_absent(
        duplicate, receive_identity_ns=1003,
        provider_session_id="process-a:1:0:2",
        provider_sequence_number=77,
    ) is True
    assert catalog.count(source="shared-index-runner") == 2
    catalog.close()


def test_sequence_allows_multiple_source_events_at_same_timestamp():
    catalog = HistoricalCatalog()
    assert catalog.ingest([record(100, sequence=1), record(100, price=101, sequence=2)]) == 2
    assert [r.sequence for r in catalog.records(source="vendor", instrument="NIFTY", timeframe="1m")] == [1, 2]
    catalog.close()


def test_callback_identity_schema_migrates_legacy_table_without_losing_rows(tmp_path):
    import sqlite3

    path = tmp_path / "legacy-callback-identity.sqlite3"
    connection = sqlite3.connect(path)
    connection.execute(
        """
        CREATE TABLE callback_observation_identity (
            source TEXT NOT NULL,
            instrument TEXT NOT NULL,
            timeframe TEXT NOT NULL,
            timestamp_ns INTEGER NOT NULL,
            receive_identity_ns INTEGER NOT NULL,
            payload_hash TEXT NOT NULL,
            committed_at_ns INTEGER NOT NULL,
            PRIMARY KEY(source, instrument, timeframe, timestamp_ns, receive_identity_ns)
        )
        """
    )
    connection.execute(
        """
        INSERT INTO callback_observation_identity
        (source,instrument,timeframe,timestamp_ns,receive_identity_ns,payload_hash,committed_at_ns)
        VALUES(?,?,?,?,?,?,?)
        """,
        ("shared-index-runner", "NSE:EQ:101", "tick", 100, 101, "legacy-hash", 102),
    )
    connection.commit()
    connection.close()

    catalog = HistoricalCatalog(str(path))
    try:
        columns = {
            row[1] for row in catalog._db.execute(
                "PRAGMA table_info(callback_observation_identity)"
            ).fetchall()
        }
        assert "provider_session_id" in columns
        assert "provider_sequence_number" in columns
        legacy = catalog._db.execute(
            """
            SELECT payload_hash,committed_at_ns,provider_session_id,provider_sequence_number
            FROM callback_observation_identity
            WHERE source=? AND instrument=? AND timeframe=? AND timestamp_ns=? AND receive_identity_ns=?
            """,
            ("shared-index-runner", "NSE:EQ:101", "tick", 100, 101),
        ).fetchone()
        assert legacy == ("legacy-hash", 102, None, None)

        event = HistoricalRecord(
            "shared-index-runner", "NSE:EQ:101", "tick", 200,
            {"price": 200}, sequence=1,
        )
        assert catalog.ingest_observation_if_identity_absent(
            event,
            receive_identity_ns=201,
            provider_session_id="migrated-session",
            provider_sequence_number=77,
            ingested_at_ns=202,
        ) is True
        index_sql = catalog._db.execute(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_callback_provider_identity'"
        ).fetchone()[0]
        assert "provider_session_id" in index_sql
        assert "provider_sequence_number" in index_sql
        assert "timestamp_ns" not in index_sql
        assert catalog.count(source="shared-index-runner") == 1
        index_rootpage = catalog._db.execute(
            "SELECT rootpage FROM sqlite_master WHERE type='index' AND name='idx_callback_provider_identity'"
        ).fetchone()[0]
    finally:
        catalog.close()

    # Reopening a shard with the current index definition must not rebuild it.
    reopened = HistoricalCatalog(str(path))
    try:
        reopened_rootpage = reopened._db.execute(
            "SELECT rootpage FROM sqlite_master WHERE type='index' AND name='idx_callback_provider_identity'"
        ).fetchone()[0]
        assert reopened_rootpage == index_rootpage
    finally:
        reopened.close()
