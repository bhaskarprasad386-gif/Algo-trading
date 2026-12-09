import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord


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


def test_callback_batch_uses_bounded_event_inserts_and_exact_duplicate_results(tmp_path):
    catalog = HistoricalCatalog(str(tmp_path / "callback.sqlite"), synchronous="FULL")
    try:
        observations = [
            (HistoricalRecord("shared-index-runner", "NFO:101", "tick", i + 100,
                              {"ltp": i}, sequence=i + 1), i + 1, None, None, i + 100)
            for i in range(130)
        ]
        statements = []
        catalog._db.set_trace_callback(statements.append)
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (True,) * 130
        event_inserts = [sql for sql in statements if sql.startswith("INSERT INTO data_catalog")]
        assert len(event_inserts) == 3
        assert catalog.records(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == tuple(
            item[0] for item in observations
        )
        assert catalog.ingest_observations_if_identity_absent_batch(observations) == (False,) * 130
        assert catalog.watermark(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == 229
    finally:
        catalog.close()


def test_callback_multirow_insert_conflict_rolls_back_all_chunks_and_identities(tmp_path):
    import sqlite3

    catalog = HistoricalCatalog(str(tmp_path / "callback-conflict.sqlite"), synchronous="FULL")
    try:
        existing = HistoricalRecord("shared-index-runner", "NFO:101", "tick", 229, {"ltp": 999}, sequence=130)
        catalog.ingest(existing)
        observations = [
            (HistoricalRecord("shared-index-runner", "NFO:101", "tick", i + 100,
                              {"ltp": i}, sequence=i + 1), i + 1, None, None, i + 100)
            for i in range(130)
        ]
        with pytest.raises(sqlite3.IntegrityError):
            catalog.ingest_observations_if_identity_absent_batch(observations)
        assert catalog.count(source="shared-index-runner", timeframe="tick") == 1
        assert catalog._db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone()[0] == 0
        assert catalog.watermark(source="shared-index-runner", instrument="NFO:101", timeframe="tick") == 229
        assert catalog.ingest_observations_if_identity_absent_batch(observations[:-1]) == (True,) * 129
    finally:
        catalog.close()
