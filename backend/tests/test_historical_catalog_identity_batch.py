"""Batched callback identity inserts preserve per-input receipts and atomicity."""
import sqlite3

import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.market_data.recorder_committed_checkpoint import read_checkpoint_witness, read_committed_checkpoint
from algo_test_support.historical_catalog_sql_probe import assert_bounded_inserts, capture_catalog_calls


def item(seq, receive, provider=None, timestamp=100):
    record = HistoricalRecord("shared", "NFO:NFO:123", "tick", timestamp,
                              {"value": seq}, seq)
    return (record, receive, "session" if provider is not None else None,
            provider, 1000 + seq)


def test_identity_insert_preserves_provider_and_receive_collision_winners(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "events.db"), synchronous="FULL")
    try:
        assert catalog.ingest_observations_if_identity_absent_batch([item(1, 1, 1)]) == (True,)
        # First candidate loses on provider identity, second shares its receive
        # identity but has a new provider sequence and must win.
        observations = [item(2, 2, 1), item(3, 2, 2), item(4, 2, 3),
                        item(5, 5, 2, timestamp=101), item(6, 6), item(6, 6)]
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (
            False, True, False, False, True, False)
        records = catalog.records(source="shared", instrument="NFO:NFO:123", timeframe="tick")
        assert [r.sequence for r in records] == [1, 3, 6]
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (False,) * 6
    finally:
        catalog.close()


@pytest.mark.skipif(sqlite3.sqlite_version_info < (3, 35, 0), reason="RETURNING unavailable")
@pytest.mark.parametrize("variable_limit,expected_inserts", [(576, 9), (4096, 3)])
def test_identity_insert_uses_bounded_sql_statements(tmp_path, variable_limit, expected_inserts):
    catalog = HistoricalCatalog(str(tmp_path / "events.db"), synchronous="FULL")
    try:
        # 9 bind variables per identity; cap stays at 256 even with ample SQLite capacity.
        catalog._db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, variable_limit)
        assert catalog._db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) == variable_limit
        observations = [item(n, n) for n in range(1, 531)]
        before = catalog._db.total_changes
        with capture_catalog_calls(catalog) as probe:
            assert catalog.ingest_observations_if_identity_absent_batch(observations) == (True,) * 530
        probe.assert_single_immediate_transaction()
        inserts = probe.inserts("INSERT OR IGNORE INTO CALLBACK_OBSERVATION_IDENTITY")
        assert_bounded_inserts(inserts, expected=expected_inserts, row_count=530,
                               columns=9, variable_limit=variable_limit)
        assert all("RETURNING" in call.sql for call in inserts)
        assert 1060 <= catalog._db.total_changes - before <= 2122
        assert read_checkpoint_witness(catalog._db, source="shared", timeframe="tick") == (530, 530)
        assert read_committed_checkpoint(catalog._db, source="shared", timeframe="tick") == (530, 530)
        assert catalog.records(source="shared", instrument="NFO:NFO:123", timeframe="tick") == tuple(
            row[0] for row in observations
        )
        before = catalog._db.total_changes
        with capture_catalog_calls(catalog) as duplicates:
            assert catalog.ingest_observations_if_identity_absent_batch(observations) == (False,) * 530
        duplicates.assert_single_immediate_transaction()
        assert_bounded_inserts(duplicates.inserts("INSERT OR IGNORE INTO CALLBACK_OBSERVATION_IDENTITY"),
                               expected=expected_inserts, row_count=530,
                               columns=9, variable_limit=variable_limit)
        assert catalog._db.total_changes == before
    finally:
        catalog.close()


def test_event_insert_error_rolls_back_entire_identity_batch(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "events.db"), synchronous="FULL")
    try:
        with pytest.raises(sqlite3.IntegrityError):
            catalog.ingest_observations_if_identity_absent_batch([item(1, 1), item(1, 2)])
        assert catalog._db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone() == (0,)
        assert catalog.records(source="shared", instrument="NFO:NFO:123", timeframe="tick") == ()
        assert catalog.ingest_observations_if_identity_absent_batch([item(1, 1), item(2, 2)]) == (True, True)
    finally:
        catalog.close()


def test_legacy_sqlite_rowcount_fallback(tmp_path, monkeypatch):
    catalog = HistoricalCatalog(str(tmp_path / "events.db"), synchronous="FULL")
    try:
        monkeypatch.setattr(sqlite3, "sqlite_version_info", (3, 34, 0))
        assert catalog.ingest_observations_if_identity_absent_batch(
            [item(1, 1), item(2, 1), item(3, 3)]) == (True, False, True)
    finally:
        catalog.close()


def test_watermark_upserts_are_bounded_and_monotone_with_duplicate_receipts(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "watermarks.db"), synchronous="FULL")
    try:
        observations = [
            (HistoricalRecord("shared", f"NFO:{n}", "tick", 200+n, {"n": n}, n),
             n, None, None, 1000+n)
            for n in range(1, 129)
        ]
        with capture_catalog_calls(catalog) as probe:
            assert catalog.ingest_observations_if_identity_absent_batch(observations) == (True,) * 128
        probe.assert_single_immediate_transaction()
        assert_bounded_inserts(probe.inserts("INSERT INTO SOURCE_WATERMARKS"),
                               expected=2, row_count=128, columns=4,
                               variable_limit=catalog._db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER),
                               max_rows_per_statement=64)
        earlier = (HistoricalRecord("shared", "NFO:1", "tick", 100, {"n": 129}, 129),
                   129, "session", 129, 1129)
        duplicate = (HistoricalRecord("shared", "NFO:1", "tick", 500, {"n": 130}, 130),
                     130, "session", 129, 1130)
        assert catalog.ingest_observations_if_identity_absent_batch([earlier, duplicate]) == (True, False)
        assert catalog._db.execute(
            "SELECT max_timestamp_ns FROM source_watermarks WHERE source='shared' AND instrument='NFO:1' AND timeframe='tick'"
        ).fetchone() == (201,)
        assert catalog._db.execute("SELECT count(*) FROM source_watermarks").fetchone() == (128,)
    finally:
        catalog.close()


def test_sql_probe_keeps_identical_calls_and_executemany_visible(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "probe.db"), synchronous="FULL")
    try:
        catalog._db.execute("CREATE TABLE probe_rows (value INTEGER)")
        catalog._db.execute("CREATE TABLE probe_trigger_rows (value INTEGER)")
        catalog._db.execute(
            "CREATE TRIGGER probe_insert AFTER INSERT ON probe_rows "
            "BEGIN INSERT INTO probe_trigger_rows VALUES(NEW.value); END"
        )
        catalog._db.commit()
        before = catalog._db.total_changes
        with capture_catalog_calls(catalog) as probe:
            probe.execute("BEGIN IMMEDIATE")
            probe.execute("INSERT INTO probe_rows VALUES (?)", (1,))
            probe.execute("INSERT INTO probe_rows VALUES (?)", (1,))
            probe.executemany("INSERT INTO probe_rows VALUES (?)", [(1,), (1,)])
            probe.commit()
        calls = probe.inserts("INSERT INTO probe_rows")
        assert len(calls) == 4
        assert [call.method for call in calls] == ["execute", "execute", "executemany", "executemany"]
        probe.assert_single_immediate_transaction()
        assert catalog._db.total_changes - before == 8
        assert catalog._db.execute("SELECT COUNT(*) FROM probe_rows").fetchone() == (4,)
        assert catalog._db.execute("SELECT COUNT(*) FROM probe_trigger_rows").fetchone() == (4,)
    finally:
        catalog.close()
