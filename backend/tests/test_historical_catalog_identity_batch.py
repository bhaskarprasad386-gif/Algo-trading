"""Batched callback identity inserts preserve per-input receipts and atomicity."""
import sqlite3

import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord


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
def test_identity_insert_uses_bounded_sql_statements(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "events.db"), synchronous="FULL")
    try:
        statements = []
        catalog._db.set_trace_callback(statements.append)
        observations = [item(n, n) for n in range(1, 129)]
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (True,) * 128
        inserts = [s for s in statements if s.lstrip().upper().startswith(
            "INSERT OR IGNORE INTO CALLBACK_OBSERVATION_IDENTITY")]
        assert len(inserts) == 2
        assert all("RETURNING" in s for s in inserts)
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
