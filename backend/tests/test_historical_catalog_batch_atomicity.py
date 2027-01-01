import sqlite3

import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.recorder_committed_checkpoint import read_checkpoint_witness, read_committed_checkpoint
from algo_test_support.historical_catalog_sql_probe import assert_bounded_inserts, capture_catalog_calls


def test_conflicting_record_rolls_back_only_the_active_batch(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "catalog.sqlite"))
    first_batch = (
        HistoricalRecord("provider", "NFO:101", "1m", 100, {"close": 100}),
        HistoricalRecord("provider", "NFO:101", "1m", 200, {"close": 200}),
    )
    assert catalog.ingest(first_batch) == 2

    conflicting_batch = (
        HistoricalRecord("provider", "NFO:101", "1m", 300, {"close": 300}),
        HistoricalRecord("provider", "NFO:101", "1m", 100, {"close": 999}),
    )

    with pytest.raises(ValueError, match="conflicting historical record identity"):
        catalog.ingest(conflicting_batch)

    assert catalog.records(
        source="provider", instrument="NFO:101", timeframe="1m"
    ) == first_batch
    assert catalog.count(source="provider", instrument="NFO:101", timeframe="1m") == 2
    assert catalog.watermark(
        source="provider", instrument="NFO:101", timeframe="1m"
    ) == 200


@pytest.mark.parametrize("variable_limit,expected_inserts", [(512, 9), (4096, 3)])
def test_callback_batch_uses_bounded_event_inserts_and_exact_duplicate_results(
    tmp_path, variable_limit, expected_inserts,
):
    catalog = HistoricalCatalog(str(tmp_path / "callback.sqlite"), synchronous="FULL")
    try:
        # Exercise both a constrained SQLite build and the 256-row application cap.
        catalog._db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, variable_limit)
        assert catalog._db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) == variable_limit
        observations = [
            (HistoricalRecord("shared-index-runner", "NFO:101", "tick", i + 100,
                              {"ltp": i}, sequence=i + 1), i + 1, None, None, i + 100)
            for i in range(530)
        ]
        # Measure actual submitted statements, not SQLite's repeated outer
        # trace text when the independent checkpoint witness triggers run.
        before = catalog._db.total_changes
        with capture_catalog_calls(catalog) as probe:
            assert catalog.ingest_observations_if_identity_absent_batch(observations) == (True,) * 530
        probe.assert_single_immediate_transaction()
        assert_bounded_inserts(probe.inserts("INSERT INTO data_catalog"),
                               expected=expected_inserts, row_count=530,
                               columns=8, variable_limit=variable_limit)
        # 530 events + identities, at most one write per row for each
        # witness, and one watermark/checkpoint write. No hidden extra
        # per-row materialization or checkpoint transactions.
        assert 1060 <= catalog._db.total_changes - before <= 2122
        assert read_checkpoint_witness(catalog._db, source="shared-index-runner", timeframe="tick") == (530, 530)
        assert read_committed_checkpoint(catalog._db, source="shared-index-runner", timeframe="tick") == (530, 530)
        assert catalog.records(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == tuple(
            item[0] for item in observations
        )
        before = catalog._db.total_changes
        with capture_catalog_calls(catalog) as duplicates:
            assert catalog.ingest_observations_if_identity_absent_batch(observations) == (False,) * 530
        duplicates.assert_single_immediate_transaction()
        assert not duplicates.inserts("INSERT INTO data_catalog")
        assert catalog._db.total_changes == before
        assert catalog.watermark(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == 629
    finally:
        catalog.close()


@pytest.mark.parametrize("variable_limit", [512, 4096])
def test_callback_multirow_insert_conflict_rolls_back_all_chunks_and_identities(tmp_path, variable_limit):
    catalog = HistoricalCatalog(str(tmp_path / "callback-conflict.sqlite"), synchronous="FULL")
    try:
        catalog._db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, variable_limit)
        assert catalog._db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) == variable_limit
        existing = HistoricalRecord("shared-index-runner", "NFO:101", "tick", 629, {"ltp": 999}, sequence=530)
        catalog.ingest(existing)
        observations = [
            (HistoricalRecord("shared-index-runner", "NFO:101", "tick", i + 100,
                              {"ltp": i}, sequence=i + 1), i + 1, None, None, i + 100)
            for i in range(530)
        ]
        with pytest.raises(sqlite3.IntegrityError):
            catalog.ingest_observations_if_identity_absent_batch(observations)
        assert catalog.count(source="shared-index-runner", timeframe="tick") == 1
        assert catalog._db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone()[0] == 0
        assert catalog.watermark(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == 629
        assert catalog.ingest_observations_if_identity_absent_batch(observations[:-1]) == (True,) * 529
    finally:
        catalog.close()


@pytest.mark.parametrize("batch", [False, True])
def test_callback_watermark_only_updates_on_advance_but_keeps_all_ticks(tmp_path, batch):
    catalog = HistoricalCatalog(str(tmp_path / "watermark.sqlite"), synchronous="FULL")
    try:
        catalog._db.execute("CREATE TABLE watermark_updates (timestamp_ns INTEGER NOT NULL)")
        catalog._db.execute(
            "CREATE TRIGGER count_watermark_updates AFTER UPDATE ON source_watermarks "
            "BEGIN INSERT INTO watermark_updates VALUES(NEW.max_timestamp_ns); END"
        )
        catalog._db.commit()
        observations = [
            (HistoricalRecord("shared-index-runner", "NFO:101", "tick", timestamp,
                              {"ltp": i}, sequence=i), i, None, None, i)
            for i, timestamp in enumerate((100, 100, 90, 110, 105, 110), 1)
        ]
        # Separate transactions model repeated coarse source times and delayed
        # observations across recorder batches. All distinct identities persist.
        for row in observations:
            if batch:
                assert catalog.ingest_observations_if_identity_absent_batch([row]) == (True,)
            else:
                record, receive_id, session, provider_seq, ingested = row
                assert catalog.ingest_observation_if_identity_absent(
                    record, receive_identity_ns=receive_id, provider_session_id=session,
                    provider_sequence_number=provider_seq, ingested_at_ns=ingested,
                )
        assert catalog._db.execute("SELECT timestamp_ns FROM watermark_updates").fetchall() == [(110,)]
        assert catalog.watermark(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == 110
        assert catalog.count(source="shared-index-runner", timeframe="tick") == 6
        assert [r.sequence for r in catalog.iter_records_by_sequence(
            source="shared-index-runner", instrument="NFO:101", timeframe="tick", after_sequence=0, limit=10,
        )] == list(range(1, 7))
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (False,) * 6
        assert catalog._db.execute("SELECT COUNT(*) FROM watermark_updates").fetchone()[0] == 1
    finally:
        catalog.close()


def test_historical_catalog_busy_timeout_precedes_wal_and_supports_read_only(tmp_path):
    import sqlite3

    db_path = tmp_path / "ro-test.sqlite3"
    writer = HistoricalCatalog(str(db_path))
    try:
        writer.ingest((HistoricalRecord("provider", "NFO:101", "1m", 100, {"close": 100}),))
        assert writer._db.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert str(writer._db.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"

        reader = HistoricalCatalog(str(db_path), read_only=True)
        try:
            assert reader.count(source="provider", timeframe="1m") == 1
            with pytest.raises(sqlite3.OperationalError):
                reader._db.execute("CREATE TABLE forbidden (x INT)")
        finally:
            reader.close()
    finally:
        writer.close()


def test_new_shard_uses_primary_key_without_duplicate_index_and_keeps_existing_shard(tmp_path):
    path = str(tmp_path / "index.sqlite")
    catalog = HistoricalCatalog(path, synchronous="FULL", wal_autocheckpoint=0)
    redundant = "idx_data_catalog_source_instrument_timeframe_ts"
    columns = ("source", "instrument", "timeframe", "timestamp_ns", "sequence")
    try:
        indexes = catalog._db.execute("PRAGMA index_list(data_catalog)").fetchall()
        assert redundant not in {row[1] for row in indexes}
        pk = next(row[1] for row in indexes if row[3] == "pk")
        assert tuple(row[2] for row in catalog._db.execute(f'PRAGMA index_info("{pk}")')) == columns
        rows = [HistoricalRecord("provider", "NFO:101", "tick", stamp, {"ltp": seq}, sequence=seq)
                for seq, stamp in enumerate((100, 100, 101), 1)]
        assert catalog.ingest(rows) == 3
        assert catalog.records(source="provider", instrument="NFO:101", timeframe="tick") == tuple(rows)
        # Existing shards are not rebuilt or migrated on open.
        catalog._db.execute(f"CREATE INDEX {redundant} ON data_catalog({','.join(columns)})")
        catalog._db.commit()
    finally:
        catalog.close()
    reopened = HistoricalCatalog(path, synchronous="FULL", wal_autocheckpoint=0)
    try:
        assert redundant in {row[1] for row in reopened._db.execute("PRAGMA index_list(data_catalog)")}
        assert reopened.records(source="provider", instrument="NFO:101", timeframe="tick") == tuple(rows)
        assert reopened._db.execute("PRAGMA quick_check").fetchone() == ("ok",)
    finally:
        reopened.close()


def test_minimal_identity_receipts_preserve_first_winner_for_both_unique_keys(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "identities.sqlite"), synchronous="FULL",
                                shared_replay_receipts=True)
    try:
        def item(sequence, timestamp, receive, provider, price):
            return (HistoricalRecord("shared-index-runner", "NFO:101", "tick", timestamp,
                                     {"ltp": price}, sequence=sequence),
                    receive, "session", provider, sequence + 1000)
        # First identity establishes a provider key. A different receive key
        # with that provider is ignored, leaving a later candidate free to
        # insert using the same receive key but a new provider identity.
        rows = [item(1, 100, 101, 1, 10),
                item(2, 101, 102, 1, 20),
                item(3, 101, 102, 2, 30),
                item(4, 101, 102, 2, 40),
                item(5, 102, 103, 3, 50)]
        assert catalog.ingest_observations_if_identity_absent_batch(rows) == (True, False, True, False, True)
        assert [row.sequence for row in catalog.iter_records_by_sequence(
            source="shared-index-runner", instrument="NFO:101", timeframe="tick",
            after_sequence=0, limit=10)] == [1, 3, 5]
        assert catalog._db.execute("SELECT sequence,previous_sequence FROM shared_replay_receipts ORDER BY sequence").fetchall() == [(1, 0), (3, 1), (5, 3)]
        assert catalog.ingest_observations_if_identity_absent_batch(rows) == (False,) * 5
        assert catalog._db.execute("PRAGMA quick_check").fetchone() == ("ok",)
    finally:
        catalog.close()


def test_identity_receipts_for_repeated_keys_keep_exact_trigger_winner(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "trigger.sqlite"), synchronous="FULL")
    try:
        catalog._db.execute(
            "CREATE TRIGGER ignore_first_identity BEFORE INSERT ON callback_observation_identity "
            "WHEN NEW.committed_at_ns=1001 BEGIN SELECT RAISE(IGNORE); END"
        )
        catalog._db.commit()
        def item(sequence):
            return (HistoricalRecord("shared-index-runner", "NFO:101", "tick", 100,
                                     {"ltp": sequence}, sequence=sequence),
                    101, "session", 1, sequence + 1000)
        assert catalog.ingest_observations_if_identity_absent_batch([item(1), item(2)]) == (False, True)
        assert catalog.records(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == (item(2)[0],)
    finally:
        catalog.close()

